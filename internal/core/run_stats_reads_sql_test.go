package core

import (
	"context"
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file pin what the run and stats reads return and which
// statements they send: the finish feed and queue-depth history, the stats, their
// series, baselines, anomalies and error groups, queue health and recent
// failures, the control history, the node, node-start and limiter listings, and
// a run's log lines. Each runs on SQLite here and on PostgreSQL, with text and
// with uuid ids, in run_stats_reads_sql_pg_test.go. Every id a fixture writes is
// minted, so it fits a uuid column.
//
// Every JSON value a fixture writes is spelled the way PostgreSQL renders a
// jsonb value (keys shortest first, ", " and ": " between them), so a read
// returns the bytes the fixture wrote on both dialects.

func TestRunStatsReads(t *testing.T) {
	t.Parallel()
	runStatsReadsSQLSuite(t, sqliteOpener)
}

func TestRunStatsReadStatementCounts(t *testing.T) {
	t.Parallel()
	runStatsReadStatementSuite(t, sqliteOpener)
}

// runStatsNow is the instant the run and stats read fixtures are read at.
//
//nolint:gochecknoglobals // shared fixture instant
var runStatsNow = time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC)

// runStatsReadsSQLSuite pins what each run and stats read returns, each on a
// database of its own.
func runStatsReadsSQLSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, c := range []struct {
		name  string
		check func(t *testing.T, db Executor)
	}{
		{"the_finish_feed", checkFinishFeedReads},
		{"stats_series_and_baselines", checkStatsReads},
		{"error_groups", checkErrorGroupReads},
		{"anomalies", checkAnomalyReads},
		{"queue_health", checkQueueHealthReads},
		{"an_empty_queue_reads_no_lag", checkEmptyQueueHealth},
		{"recent_failures", checkRecentFailureReads},
		{"the_control_history", checkAuditReads},
		{"node_starts", checkNodeStartReads},
		{"nodes", checkNodeReads},
		{"limits", checkLimitReads},
		{"queue_depth_history", checkQueueHistoryReads},
		{"run_log_lines", checkRunLogReads},
		{"reads_inside_a_callers_transaction", checkReadsInATransaction},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			c.check(t, open(t))
		})
	}
}

// feedFixture is the finish feed's fixture as seeded: the run ids in the
// order the feed reads them, and the runs by id.
type feedFixture struct {
	order []string
	runs  map[string]histRun
	gone  string // a run whose job_runs row is deleted, its finish entry kept
	late  string // a run inside the settle window
}

// seedFeedFixture writes runs finishing over the last hour, three of them at
// one instant, one at the horizon itself, one inside the settle window, a legacy
// run whose kind and queue resolve through its job, and a failed, superseded
// and gone run among them.
func seedFeedFixture(t testing.TB, db Executor) feedFixture {
	t.Helper()
	horizon := runStatsNow.Add(-DefaultFeedSettle)
	tie := runStatsNow.Add(-20 * time.Minute)
	f := feedFixture{runs: map[string]histRun{}}
	var runs []histRun
	add := func(r histRun) string {
		r.ID, r.JobID = ids.NewID(), mintIDAt(r.FinishedAt.Add(-time.Minute))
		if r.Queue == "" {
			r.Queue = "feed-main"
		}
		runs = append(runs, r)
		f.runs[r.ID] = r
		return r.ID
	}
	add(okRun("feed.alpha", runStatsNow.Add(-50*time.Minute), 100))
	failed := discardRun("feed.beta", runStatsNow.Add(-40*time.Minute))
	failed.Queue, failed.ErrorClass, failed.ErrorMessage = "feed-bulk", ErrorPermanent, "refused"
	add(failed)
	for range 3 {
		add(okRun("feed.alpha", tie, 200))
	}
	superseded := okRun("feed.beta", runStatsNow.Add(-15*time.Minute), 300)
	superseded.Superseded, superseded.JobState = true, ""
	add(superseded)
	legacy := okRun("feed.gamma", runStatsNow.Add(-10*time.Minute), 400)
	legacy.Legacy, legacy.JobState, legacy.WaitMs = true, "", -1
	add(legacy)
	f.gone = add(okRun("feed.alpha", runStatsNow.Add(-8*time.Minute), 500))
	add(okRun("feed.beta", horizon, 600))
	f.late = add(okRun("feed.alpha", runStatsNow.Add(-time.Second), 700))
	seedHistory(t, db, runs)
	mustExec(t, db, "DELETE FROM job_runs WHERE id = $1", f.gone)

	for id := range f.runs {
		f.order = append(f.order, id)
	}
	sort.Slice(f.order, func(i, j int) bool {
		a, b := f.runs[f.order[i]], f.runs[f.order[j]]
		if !a.FinishedAt.Equal(b.FinishedAt) {
			return a.FinishedAt.Before(b.FinishedAt)
		}
		return f.order[i] < f.order[j]
	})
	return f
}

// without returns ids with every id in drop left out.
func without(ids []string, drop ...string) []string {
	return slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return slices.Contains(drop, id) })
}

// checkFinishFeedReads pins the feed: every settled finish once, in (finish
// time, run id) order, across pages that split a tie; a gone run skipped and
// passed; the first poll from the horizon; the filters; and every field.
func checkFinishFeedReads(t *testing.T, db Executor) {
	t.Helper()
	f := seedFeedFixture(t, db)
	ctx := fixedClockCtx(runStatsNow)
	settled := without(f.order, f.gone, f.late)

	var read []string
	p := ListRunFinishesParams{Since: runStatsNow.Add(-time.Hour), Limit: 2}
	for pages := 0; ; pages++ {
		require.Less(t, pages, 20, "the pages end")
		page, err := ListRunFinishes(ctx, db, p)
		require.NoError(t, err)
		require.NotNil(t, page.Finishes)
		read = append(read, feedRunIDs(page)...)
		if len(page.Finishes) == 0 {
			break
		}
		p.After, p.Since = page.NextCursor, time.Time{}
	}
	assert.Equal(t, settled, read, "every settled finish once, in order; the gone run passed")

	first, err := ListRunFinishes(ctx, db, ListRunFinishesParams{})
	require.NoError(t, err)
	assert.Equal(t, []string{settled[len(settled)-1]}, feedRunIDs(first), "a first poll reads the horizon's finish")
	later, err := ListRunFinishes(fixedClockCtx(runStatsNow.Add(time.Minute)), db, ListRunFinishesParams{After: first.NextCursor})
	require.NoError(t, err)
	assert.Equal(t, []string{f.late}, feedRunIDs(later), "the finish the settle window held back")

	byKind, err := ListRunFinishes(ctx, db, ListRunFinishesParams{Since: runStatsNow.Add(-time.Hour), Kinds: []string{"feed.gamma"}})
	require.NoError(t, err)
	require.Len(t, byKind.Finishes, 1, "a legacy run's kind resolves through its job")
	legacy := byKind.Finishes[0]
	assert.Equal(t, "feed-main", legacy.Queue, "and so does its queue")
	byQueue, err := ListRunFinishes(ctx, db, ListRunFinishesParams{Since: runStatsNow.Add(-time.Hour), Queues: []string{"feed-bulk"}})
	require.NoError(t, err)
	require.Len(t, byQueue.Finishes, 1)

	failed := byQueue.Finishes[0]
	r := f.runs[failed.RunID]
	duration := 50
	assert.Equal(t, RunFinish{
		FinishedAt: r.FinishedAt, RunID: r.ID, JobID: r.JobID, Kind: "feed.beta", Queue: "feed-bulk", Attempt: 1,
		Outcome: string(OutcomeError), JobState: string(StateDiscarded), ErrorClass: string(ErrorPermanent),
		DurationMs: &duration,
	}, finishUTC(failed), "every field of a finish")
	all, err := ListRunFinishes(ctx, db, ListRunFinishesParams{Since: runStatsNow.Add(-time.Hour), Kinds: []string{"feed.beta"}})
	require.NoError(t, err)
	var superseded []bool
	for _, fin := range all.Finishes {
		superseded = append(superseded, fin.Superseded)
	}
	assert.Equal(t, []bool{false, true, false}, superseded, "the superseded attempt is flagged")
}

// finishUTC returns f with its finish time in UTC.
func finishUTC(f RunFinish) RunFinish {
	f.FinishedAt = f.FinishedAt.UTC()
	return f
}

// statsFixtureSpan is how much history the stats fixture spans, from
// rollupBase.
const statsFixtureSpan = 12 * time.Hour

// seedStatsFixture writes 800 runs over statsFixtureSpan, every outcome, legacy
// and superseded runs among them, and rolls the first six hours up, so a window
// over the span is served from rolled hours with a raw head and a raw tail.
func seedStatsFixture(t testing.TB, db Executor) []histRun {
	t.Helper()
	rng := rand.New(rand.NewPCG(21, 4)) //nolint:gosec // deterministic test data
	runs := randomHistory(rng, 800, rollupBase, statsFixtureSpan)
	seedHistory(t, db, runs)
	res := rollupAll(t, db, rollupBase.Add(6*time.Hour+defaultStatsRollupGrace))
	require.True(t, res.Watermark.Equal(rollupBase.Add(6*time.Hour)), "rolled through %s", res.Watermark)
	return runs
}

// checkStatsReads pins Stats, StatsSeries and Baselines over rolled and raw
// hours: each equals the same window aggregated entirely from raw job_runs,
// under every filter and grouping, and the totals count every run and insert.
func checkStatsReads(t *testing.T, db Executor) {
	t.Helper()
	runs := seedStatsFixture(t, db)
	ctx := fixedClockCtx(rollupBase.Add(statsFixtureSpan))
	from, to := rollupBase.Add(30*time.Minute), rollupBase.Add(11*time.Hour+20*time.Minute)

	p, _, err := readStatsProgress(ctx, db)
	require.NoError(t, err)

	res, err := Stats(ctx, db, StatsParams{From: from, To: to, MaxRawSpan: -1})
	require.NoError(t, err)
	assert.Equal(t, StatsCoverage{
		RolledFrom: p.From, RolledThrough: rollupBase.Add(6 * time.Hour),
		RawFrom: rollupBase.Add(6 * time.Hour), RawTo: to, RawSpan: 30*time.Minute + 5*time.Hour + 20*time.Minute,
	}, coverageUTC(res.Coverage), "a raw head, rolled hours and a raw tail")
	var finished, enqueued int64
	for _, r := range runs {
		if !r.FinishedAt.Before(from) && r.FinishedAt.Before(to) {
			finished++
		}
		if !r.EnqueuedAt.Before(from) && r.EnqueuedAt.Before(to) {
			enqueued++
		}
	}
	assert.Equal(t, finished, res.Total.Attempts+res.Total.Superseded, "every run finished in the window, once")
	assert.Equal(t, enqueued, res.Total.Enqueued, "every job inserted in the window")

	for _, f := range oracleFilters {
		for _, groupBy := range []StatsGroupBy{"", StatsByQueue, StatsByKindQueue} {
			got, err := Stats(ctx, db, StatsParams{
				From: from, To: to, Kind: f.Kind, Queue: f.Queue, MaxRawSpan: -1, GroupBy: groupBy,
			})
			require.NoError(t, err)
			wantKinds, wantTotal := rawGroupedStats(t, db, from, to, f, groupBy)
			assert.Equal(t, wantKinds, got.Kinds, "filter %+v grouped %q", f, groupBy)
			assert.Equal(t, wantTotal, got.Total, "filter %+v grouped %q", f, groupBy)
		}
		checkSeriesOracle(t, db, from, to, f, IntervalHour, time.UTC)
	}
	checkSeriesOracle(t, db, rollupBase, rollupBase.Add(statsFixtureSpan), statsFilter{}, IntervalDay, time.UTC)

	baselines, err := Baselines(ctx, db, 3*time.Hour)
	require.NoError(t, err)
	assert.Equal(t, rawBaselines(t, db, rollupBase.Add(3*time.Hour), rollupBase.Add(6*time.Hour)), baselinesUTC(baselines),
		"baselines are the rolled hours' runs per kind")
	whole, err := Baselines(ctx, db, 0)
	require.NoError(t, err)
	assert.Equal(t, rawBaselines(t, db, maxTime(p.To.Add(-7*24*time.Hour), p.From), p.To), baselinesUTC(whole),
		"the zero window is a week of rolled hours")
}

// rawBaselines is the baselines oracle: the runs finished in [from, to)
// aggregated raw, merged per kind, a kind with only inserts left out.
func rawBaselines(t *testing.T, db Executor, from, to time.Time) []Baseline {
	t.Helper()
	aggs, err := aggregateRuns(fixedClockCtx(to), db, from, to, statsFilter{})
	require.NoError(t, err)
	byKind := map[string]*runAgg{}
	for _, a := range aggs {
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
	out := make([]Baseline, 0, len(byKind))
	for kind, a := range byKind {
		out = append(out, baselineFromAgg(kind, a, from, to))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Kind < out[j].Kind })
	return out
}

// coverageUTC returns c with every time in UTC.
func coverageUTC(c StatsCoverage) StatsCoverage {
	c.RolledFrom, c.RolledThrough, c.RawFrom, c.RawTo = c.RolledFrom.UTC(), c.RolledThrough.UTC(), c.RawFrom.UTC(), c.RawTo.UTC()
	return c
}

// baselinesUTC returns bs with every time in UTC.
func baselinesUTC(bs []Baseline) []Baseline {
	out := slices.Clone(bs)
	for i := range out {
		out[i].From, out[i].To = out[i].From.UTC(), out[i].To.UTC()
	}
	return out
}

// checkErrorGroupReads pins ErrorGroups over rolled and raw hours: the groups
// equal those aggregated from raw job_runs, filtered by kind and fingerprint,
// with hourly counts; a group first seen in a rolled hour before the window
// reports that run's finish time, and the start of its hour once retention has
// deleted the run.
func checkErrorGroupReads(t *testing.T, db Executor) {
	t.Helper()
	seedStatsFixture(t, db)
	ctx := fixedClockCtx(rollupBase.Add(statsFixtureSpan))
	p, _, err := readStatsProgress(ctx, db)
	require.NoError(t, err)
	from, to := rollupBase.Add(3*time.Hour+30*time.Minute), rollupBase.Add(11*time.Hour+20*time.Minute)

	var lookedBack *ErrorGroup
	for _, kind := range []string{"", "beta"} {
		got, err := ErrorGroups(ctx, db, ErrorGroupsParams{
			From: from, To: to, Kind: kind, Limit: MaxReadLimit, WithHourly: true, MaxRawSpan: -1,
		})
		require.NoError(t, err)
		want := rawErrorGroups(t, db, from, to, kind, p)
		require.NotEmpty(t, want)
		assert.Equal(t, want, got.Groups, "kind %q", kind)
		for i := range got.Groups {
			if g := got.Groups[i]; lookedBack == nil && g.FirstSeen.Before(rollupBase.Add(3*time.Hour)) {
				lookedBack = &g
			}
		}
	}
	require.NotNil(t, lookedBack, "a group was first seen in a rolled hour before the window")

	one, err := ErrorGroups(ctx, db, ErrorGroupsParams{
		From: from, To: to, Kind: lookedBack.Kind, Fingerprint: lookedBack.Fingerprint, MaxRawSpan: -1,
	})
	require.NoError(t, err)
	want := *lookedBack
	want.Hourly = nil
	assert.Equal(t, []ErrorGroup{want}, one.Groups, "a fingerprint's group alone")

	mustExec(t, db, "DELETE FROM job_runs WHERE id = $1", lookedBack.FirstRunID)
	gone, err := ErrorGroups(ctx, db, ErrorGroupsParams{
		From: from, To: to, Kind: lookedBack.Kind, Fingerprint: lookedBack.Fingerprint, MaxRawSpan: -1,
	})
	require.NoError(t, err)
	require.Len(t, gone.Groups, 1)
	assert.Equal(t, lookedBack.FirstRunID, gone.Groups[0].FirstRunID, "the rollup keeps the first run's id")
	assert.True(t, floorHour(lookedBack.FirstSeen).Equal(gone.Groups[0].FirstSeen),
		"and its hour once the run is gone: %s", gone.Groups[0].FirstSeen)
}

// anomalyFixtureWant is what Anomalies reports over the anomaly fixture's
// latest hour: a duration regression four hours in, so not its onset.
//
//nolint:gochecknoglobals // shared fixture
var anomalyFixtureWant = []Anomaly{{
	Kind: "medium", Signal: SignalDurationRegression, Hour: rollupBase.Add((noiseHours - 1) * time.Hour),
	Metric: "p50", Recent: 1545, Baseline: 445, Ratio: 1545.0 / 445, Samples: 23, BaselineSamples: 6495,
}}

// checkAnomalyReads pins Anomalies over synthesized rolled hours with an
// injected regression: the latest hour's report, value for value, and one onset
// over the hours the regression lasts.
func checkAnomalyReads(t *testing.T, db Executor) {
	t.Helper()
	ctx := fixedClockCtx(rollupBase.Add(noiseHours * time.Hour))
	empty, err := Anomalies(ctx, db, AnomalyParams{})
	require.NoError(t, err)
	assert.Equal(t, []Anomaly{}, empty, "nothing is rolled up yet")

	rng := rand.New(rand.NewPCG(5, 5)) //nolint:gosec // deterministic test data
	regressAt := noiseHours - 4
	synthesizeRollups(t, db, rng, rollupBase, injection{kind: "medium", from: regressAt, hours: 4, durationMult: 4})
	latest, err := Anomalies(ctx, db, AnomalyParams{})
	require.NoError(t, err)
	for i := range latest {
		latest[i].Hour = latest[i].Hour.UTC()
	}
	assert.Equal(t, anomalyFixtureWant, latest)

	var onsetHours []time.Time
	for h := regressAt - 1; h < noiseHours; h++ {
		got, err := Anomalies(ctx, db, AnomalyParams{Hour: rollupBase.Add(time.Duration(h) * time.Hour)})
		require.NoError(t, err)
		for _, a := range got {
			if a.Onset {
				onsetHours = append(onsetHours, a.Hour.UTC())
			}
		}
	}
	assert.Len(t, onsetHours, 1, "one onset")
}

// healthJob is one job of the queue-health fixture: its state, when it is due
// relative to now, and whether it is soft-deleted.
type healthJob struct {
	state   JobState
	due     time.Duration
	deleted bool
}

// seedHealthJobs writes jobs, each with a minted id, and returns their ids.
func seedHealthJobs(t testing.TB, db Executor, now time.Time, jobs ...healthJob) []string {
	t.Helper()
	ids := make([]string, len(jobs))
	for i, j := range jobs {
		at := now.Add(j.due)
		row := jobRow{
			ID: mintIDAt(now.Add(-time.Hour + time.Duration(i)*time.Second)), Kind: "health.kind", Queue: "health-q",
			State: string(j.state), MaxAttempts: 3, CreatedAt: now.Add(-time.Hour), UpdatedAt: now.Add(-time.Hour),
			ScheduledAt: at,
		}
		if isTerminalStateString(row.State) {
			row.FinalizedAt = &at
		}
		seedJob(t, db, row)
		if j.deleted {
			softDeleteJobAt(t, db, row.ID, now.Add(-time.Minute))
		}
		ids[i] = row.ID
	}
	return ids
}

// checkQueueHealthReads pins SampleQueueHealth: soft-deleted jobs count
// nowhere, not even as the oldest ready job, and succeeded jobs are not
// counted.
func checkQueueHealthReads(t *testing.T, db Executor) {
	t.Helper()
	seedHealthJobs(t, db, runStatsNow,
		healthJob{state: StateAvailable, due: -10 * time.Minute},
		healthJob{state: StateAvailable, due: -30 * time.Minute, deleted: true},
		healthJob{state: StateRetryable, due: -5 * time.Minute},
		healthJob{state: StateScheduled, due: 10 * time.Minute},
		healthJob{state: StateScheduled, due: 20 * time.Minute, deleted: true},
		healthJob{state: StateRunning, due: -time.Hour},
		healthJob{state: StateRunning, due: -time.Hour, deleted: true},
		healthJob{state: StateDiscarded, due: -time.Hour},
		healthJob{state: StateDiscarded, due: -time.Hour, deleted: true},
		healthJob{state: StateSucceeded, due: -time.Hour},
		healthJob{state: StatePaused, due: -time.Hour},
		healthJob{state: StateCancelled, due: -time.Hour, deleted: true},
	)
	got, err := SampleQueueHealth(fixedClockCtx(runStatsNow), db)
	require.NoError(t, err)
	got.SampledAt = got.SampledAt.UTC()
	assert.Equal(t, QueueHealth{
		CountsByState: map[string]int64{
			string(StateAvailable): 1, string(StateRetryable): 1, string(StateScheduled): 1,
			string(StateRunning): 1, string(StateDiscarded): 1, string(StatePaused): 1,
		},
		Ready: 2, InFlight: 1, ScheduledAhead: 1, OldestReadyAge: 10 * time.Minute, Held: []HeldCount{}, SampledAt: runStatsNow,
	}, got)
}

// checkEmptyQueueHealth pins an empty queue's sample: nothing ready, so no
// oldest-ready read and no lag, in three statements.
func checkEmptyQueueHealth(t *testing.T, db Executor) {
	t.Helper()
	seedHealthJobs(t, db, runStatsNow,
		healthJob{state: StateScheduled, due: 10 * time.Minute},
		healthJob{state: StateSucceeded, due: -time.Hour},
	)
	sqls, session := recordPoolStatements(t, db)
	got, err := SampleQueueHealth(fixedClockCtx(runStatsNow), session)
	require.NoError(t, err)
	assert.Zero(t, got.Ready)
	assert.Zero(t, got.OldestReadyAge, "no lag")
	assert.EqualValues(t, 1, got.ScheduledAhead)
	assert.Len(t, *sqls, 3, "no oldest-ready read: %v", *sqls)
}

// seedFailure writes a discarded job finalized at finalized, with one failed
// run per attempt, the last ending it with message; it returns the job's id.
func seedFailure(t testing.TB, db Executor, finalized time.Time, attempts int, message string, deleted bool) string {
	t.Helper()
	id := mintIDAt(finalized.Add(-time.Hour))
	row := jobRow{
		ID: id, Kind: "fail.kind", Queue: "fail-q", State: string(StateDiscarded), Attempt: attempts,
		MaxAttempts: attempts, CreatedAt: finalized.Add(-time.Hour), UpdatedAt: finalized,
		ScheduledAt: finalized.Add(-time.Hour), FinalizedAt: &finalized,
	}
	seedJob(t, db, row)
	if deleted {
		softDeleteJobAt(t, db, row.ID, finalized)
	}
	for attempt := 1; attempt <= attempts; attempt++ {
		class, msg := string(ErrorTransient), "retry "+message
		if attempt == attempts {
			class, msg = string(ErrorPermanent), message
		}
		seedRun(t, db, jobRunRow{
			ID: ids.NewID(), JobID: id, Attempt: attempt, Kind: row.Kind, Queue: row.Queue, ExecutorID: "w",
			StartedAt: finalized.Add(-time.Minute), Outcome: string(OutcomeError), ErrorClass: &class,
			ErrorMessage: &msg, CreatedAt: finalized.Add(-time.Minute),
		})
	}
	return id
}

// checkRecentFailureReads pins RecentFailures: newest first, the final
// attempt's error, Since and Limit, a soft-deleted job left off the page, and
// the error of a job soft-deleted between the page and its errors still read,
// since the read of the errors is not scoped to live jobs.
func checkRecentFailureReads(t *testing.T, db Executor) {
	t.Helper()
	ctx := fixedClockCtx(runStatsNow)
	f1 := seedFailure(t, db, runStatsNow.Add(-time.Minute), 2, "f1 ended", false)
	f2 := seedFailure(t, db, runStatsNow.Add(-2*time.Minute), 1, "f2 ended", false)
	seedFailure(t, db, runStatsNow.Add(-30*time.Second), 1, "deleted", true)
	f3 := seedFailure(t, db, runStatsNow.Add(-365*24*time.Hour), 1, "f3 ended", false)

	views, err := RecentFailures(ctx, db, RecentFailuresParams{Limit: 10})
	require.NoError(t, err)
	at := func(d time.Duration) time.Time { return runStatsNow.Add(d) }
	want := []FailureView{
		{JobID: f1, Kind: "fail.kind", Queue: "fail-q", Attempt: 2, FinalizedAt: at(-time.Minute), ErrorClass: string(ErrorPermanent), ErrorMessage: "f1 ended"},
		{JobID: f2, Kind: "fail.kind", Queue: "fail-q", Attempt: 1, FinalizedAt: at(-2 * time.Minute), ErrorClass: string(ErrorPermanent), ErrorMessage: "f2 ended"},
		{JobID: f3, Kind: "fail.kind", Queue: "fail-q", Attempt: 1, FinalizedAt: at(-365 * 24 * time.Hour), ErrorClass: string(ErrorPermanent), ErrorMessage: "f3 ended"},
	}
	assert.Equal(t, want, failuresUTC(views), "newest first, the soft-deleted job left out, no lower bound without a Since")
	since, err := RecentFailures(ctx, db, RecentFailuresParams{Since: at(-time.Hour)})
	require.NoError(t, err)
	assert.Equal(t, want[:2], failuresUTC(since))
	limited, err := RecentFailures(ctx, db, RecentFailuresParams{Limit: 1})
	require.NoError(t, err)
	assert.Equal(t, want[:1], failuresUTC(limited))

	// f2 is soft-deleted after the page is read and before its errors are.
	session := testDBOf(t, db).session()
	var once sync.Once
	hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.Contains(normalizeSQL(query), "FROM job_runs") {
			once.Do(func() {
				mustExec(t, db, "UPDATE jobs SET deleted_at = $1 WHERE id = $2", runStatsNow, f2)
			})
		}
		return nil
	}})
	raced, err := RecentFailures(ctx, session, RecentFailuresParams{Since: at(-time.Hour)})
	require.NoError(t, err)
	assert.Equal(t, want[:2], failuresUTC(raced), "the errors are read for the page as it was read")
}

// failuresUTC returns views with every time in UTC.
func failuresUTC(views []FailureView) []FailureView {
	out := slices.Clone(views)
	for i := range out {
		out[i].FinalizedAt = out[i].FinalizedAt.UTC()
	}
	return out
}

// auditFixture is the control-history fixture as seeded.
type auditFixture struct {
	rows    map[string]jobAuditRow
	paged   []string // the paged target's entries, oldest first
	target  string
	another string // an entry about another target
}

// seedAuditFixture writes ten entries about one job, seven of them at one
// instant, and entries about a queue and a periodic by a user and an agent.
func seedAuditFixture(t testing.TB, db Executor) auditFixture {
	t.Helper()
	f := auditFixture{rows: map[string]jobAuditRow{}, target: ids.NewID()}
	add := func(row jobAuditRow) string {
		row.ID = ids.NewID()
		if row.ActorType == "" {
			row.ActorType = string(ActorSystem)
		}
		if len(row.Details) == 0 {
			row.Details = jsonText(`{}`)
		}
		seedAuditEntry(t, db, row)
		f.rows[row.ID] = row
		return row.ID
	}
	tie := auditBase.Add(time.Hour)
	for i := range 10 {
		at := tie
		if i < 3 {
			at = auditBase.Add(time.Duration(i) * time.Minute)
		}
		f.paged = append(f.paged, add(jobAuditRow{
			CreatedAt: at, TargetType: string(AuditTargetJob), TargetID: f.target, Action: string(AuditRetried),
			Details: jsonText(`{"n": 1, "from_state": "discarded"}`),
		}))
	}
	sort.Slice(f.paged, func(i, j int) bool {
		a, b := f.rows[f.paged[i]], f.rows[f.paged[j]]
		if !a.CreatedAt.Equal(b.CreatedAt) {
			return a.CreatedAt.Before(b.CreatedAt)
		}
		return a.ID < b.ID
	})
	f.another = add(jobAuditRow{
		CreatedAt: tie, TargetType: string(AuditTargetQueue), TargetID: "audit-q", Action: string(AuditPaused),
		ActorType: string(ActorUser), ActorID: "ops@example.com", Reason: "maintenance", Source: "cli",
		RequestID: "req-1", Details: jsonText(`{"queue": "audit-q"}`),
	})
	add(jobAuditRow{
		CreatedAt: auditBase.Add(2 * time.Hour), TargetType: string(AuditTargetPeriodic), TargetID: "nightly",
		Action: string(AuditTriggered), ActorType: string(ActorAgent), ActorID: "agent-7",
	})
	return f
}

// auditIDs returns the ids of entries, in order.
func auditIDs(entries []AuditEntry) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.ID
	}
	return out
}

// checkAuditReads pins ListAudit: both orders page through ties without a
// skip or a repeat, every filter, and an entry's fields, its details as stored.
func checkAuditReads(t *testing.T, db Executor) {
	t.Helper()
	f := seedAuditFixture(t, db)
	ctx := context.Background()
	newest := slices.Clone(f.paged)
	slices.Reverse(newest)
	p := ListAuditParams{TargetType: AuditTargetJob, TargetID: f.target, Limit: 3}
	assert.Equal(t, newest, readAllAudit(t, db, p), "newest first")
	p.Order = AuditOldest
	assert.Equal(t, f.paged, readAllAudit(t, db, p), "oldest first")

	read := func(p ListAuditParams) []string {
		t.Helper()
		page, err := ListAudit(ctx, db, p)
		require.NoError(t, err)
		return auditIDs(page.Entries)
	}
	assert.Len(t, read(ListAuditParams{Limit: MaxReadLimit}), 12, "the whole feed")
	assert.Equal(t, []string{f.another}, read(ListAuditParams{TargetType: AuditTargetQueue}))
	assert.Len(t, read(ListAuditParams{Actions: []AuditAction{AuditPaused, AuditTriggered}}), 2)
	assert.Len(t, read(ListAuditParams{ActorType: ActorAgent}), 1)
	assert.Equal(t, []string{f.another}, read(ListAuditParams{ActorID: "ops@example.com"}))
	assert.Len(t, read(ListAuditParams{Since: auditBase.Add(time.Minute), Until: auditBase.Add(time.Hour)}), 2,
		"[Since, Until)")
	assert.Len(t, read(ListAuditParams{Since: auditBase.Add(time.Hour)}), 9)
	assert.Empty(t, read(ListAuditParams{TargetType: AuditTargetNode}))

	page, err := ListAudit(ctx, db, ListAuditParams{TargetType: AuditTargetQueue, TargetID: "audit-q"})
	require.NoError(t, err)
	require.Len(t, page.Entries, 1)
	row := f.rows[f.another]
	assert.Equal(t, AuditEntry{
		ID: row.ID, CreatedAt: row.CreatedAt, TargetType: AuditTargetQueue, TargetID: "audit-q", Action: AuditPaused,
		Actor: Actor{
			Type: ActorUser, ID: "ops@example.com", Reason: "maintenance", Source: "cli", RequestID: "req-1",
		},
		Details: json.RawMessage(`{"queue": "audit-q"}`),
	}, page.Entries[0], "every field, the details byte for byte")
	page, err = ListAudit(ctx, db, ListAuditParams{TargetType: AuditTargetJob, TargetID: f.target, Limit: 1})
	require.NoError(t, err)
	assert.Equal(t, `{"n": 1, "from_state": "discarded"}`, string(page.Entries[0].Details))
}

// nodeStartsFixture is the node-start fixture as seeded: the ids of the rows
// in the window, in (started_at, id) order.
type nodeStartsFixture struct {
	inWindow []string
	since    time.Time
	until    time.Time
}

// seedNodeStartsFixture writes nine node rows, four sharing one start, and
// one row before and one after the window.
func seedNodeStartsFixture(t testing.TB, db Executor) nodeStartsFixture {
	t.Helper()
	f := nodeStartsFixture{since: nodeStartsBase, until: nodeStartsBase.Add(10 * time.Hour)}
	started := map[string]time.Time{}
	write := func(at time.Time, stopped bool) string {
		id := ids.NewID()
		row := jobNodeRow{
			ID: id, ExecutorID: "executor-" + id, Version: "v1.2", CommitHash: "c0ffee", StartedAt: at,
			HeartbeatAt: at.Add(time.Minute), Runners: jsonText(`[{"queues": ["default"], "executor_class": "gpu"}]`),
			Kinds: jsonText(`[]`),
		}
		if stopped {
			end := at.Add(time.Hour)
			row.StoppedAt = &end
		}
		seedNode(t, db, row)
		started[id] = at
		return id
	}
	for i := range 5 {
		f.inWindow = append(f.inWindow, write(nodeStartsBase.Add(time.Duration(i)*time.Hour), i%2 == 0))
	}
	for range 4 {
		f.inWindow = append(f.inWindow, write(nodeStartsBase.Add(2*time.Hour), false))
	}
	write(nodeStartsBase.Add(-time.Minute), true)
	write(f.until, false)
	sort.Slice(f.inWindow, func(i, j int) bool {
		a, b := started[f.inWindow[i]], started[f.inWindow[j]]
		if !a.Equal(b) {
			return a.Before(b)
		}
		return f.inWindow[i] < f.inWindow[j]
	})
	return f
}

// checkNodeStartReads pins ListNodeStarts: every start in the window once, in
// (started_at, id) order, across pages that split a tie, with its fields.
func checkNodeStartReads(t *testing.T, db Executor) {
	t.Helper()
	f := seedNodeStartsFixture(t, db)
	ctx := fixedClockCtx(f.until.Add(time.Hour))
	starts := walkNodeStarts(t, ctx, db, NodeStartsParams{Since: f.since, Until: f.until, Limit: 2}, nil)
	assert.Equal(t, f.inWindow, nodeStartIDs(starts))
	assert.Equal(t, NodeStart{
		NodeID: f.inWindow[0], Version: "v1.2", Commit: "c0ffee", ExecutorClass: "gpu", StartedAt: f.since,
	}, nodeStartUTC(starts[0]))
	all := walkNodeStarts(t, ctx, db, NodeStartsParams{Limit: 3}, nil)
	assert.Len(t, all, 11, "no Since reads from the oldest row, no Until up to now")
}

// nodeStartUTC returns s with its start in UTC.
func nodeStartUTC(s NodeStart) NodeStart {
	s.StartedAt = s.StartedAt.UTC()
	return s
}

// nodesFixture is the node-listing fixture: the ids of its nodes by name.
type nodesFixture map[string]string

// seedNodesFixture writes a fresh scheduler node, a stale one, a draining one
// with work in flight and a drained one, one stopped an hour ago and one
// stopped three days ago.
func seedNodesFixture(t testing.TB, db Executor) nodesFixture {
	t.Helper()
	f := nodesFixture{}
	at := func(d time.Duration) time.Time { return runStatsNow.Add(d) }
	write := func(name string, started, heartbeat time.Duration, row jobNodeRow) {
		row.ID = ids.NewID()
		row.StartedAt, row.HeartbeatAt = at(started), at(heartbeat)
		seedNode(t, db, row)
		f[name] = row.ID
	}
	requested := at(-2 * time.Minute)
	stoppedRecently, stoppedLong := at(-time.Hour), at(-72*time.Hour)
	write("fresh", -3*time.Hour, -10*time.Second, jobNodeRow{
		Version: "v2.0", CommitHash: "abc123", Scheduler: true,
		Runners: jsonText(`[{"name": "mail", "queues": ["mail", "default"], "in_flight": 2, "concurrency": 8, "executor_class": "cpu"}]`),
		Kinds:   jsonText(`["mail.send", "report.build"]`),
	})
	write("stale", -4*time.Hour, -5*time.Minute, jobNodeRow{})
	write("draining", -5*time.Hour, -time.Second, jobNodeRow{
		Draining: true, DrainRequestedAt: &requested,
		Runners: jsonText(`[{"queues": ["default"], "in_flight": 1, "concurrency": 4, "executor_class": ""}]`),
	})
	write("drained", -6*time.Hour, -time.Second, jobNodeRow{
		Draining: true, DrainRequestedAt: &requested,
		Runners: jsonText(`[{"queues": ["default"], "in_flight": 0, "concurrency": 4, "executor_class": ""}]`),
	})
	write("stopped", -2*time.Hour, -time.Hour, jobNodeRow{StoppedAt: &stoppedRecently})
	write("long-stopped", -96*time.Hour, -72*time.Hour, jobNodeRow{StoppedAt: &stoppedLong})
	return f
}

// checkNodeReads pins ListNodes: the live nodes newest start first, then the
// stopped ones StoppedSince reaches; stale and drained derived; every field of
// a node, its JSON decoded.
func checkNodeReads(t *testing.T, db Executor) {
	t.Helper()
	f := seedNodesFixture(t, db)
	ctx := fixedClockCtx(runStatsNow)
	live, err := ListNodes(ctx, db, ListNodesParams{})
	require.NoError(t, err)
	assert.Equal(t, []string{f["fresh"], f["stale"], f["draining"], f["drained"]}, nodeIDs(live))
	withStopped, err := ListNodes(ctx, db, ListNodesParams{StoppedSince: runStatsNow.Add(-2 * time.Hour)})
	require.NoError(t, err)
	assert.Equal(t, []string{f["fresh"], f["stale"], f["draining"], f["drained"], f["stopped"]}, nodeIDs(withStopped))
	limited, err := ListNodes(ctx, db, ListNodesParams{Limit: 2})
	require.NoError(t, err)
	assert.Equal(t, []string{f["fresh"], f["stale"]}, nodeIDs(limited))

	assert.True(t, nodeByID(t, live, f["stale"]).Stale)
	assert.False(t, nodeByID(t, live, f["draining"]).Drained, "work is in flight")
	assert.True(t, nodeByID(t, live, f["drained"]).Drained)
	fresh := nodeByID(t, live, f["fresh"])
	fresh.StartedAt, fresh.HeartbeatAt = fresh.StartedAt.UTC(), fresh.HeartbeatAt.UTC()
	assert.Equal(t, NodeInfo{
		ID: f["fresh"], ExecutorID: "host-" + f["fresh"] + ":42", Host: "host-" + f["fresh"], Version: "v2.0",
		Commit: "abc123", StartedAt: runStatsNow.Add(-3 * time.Hour), HeartbeatAt: runStatsNow.Add(-10 * time.Second),
		Scheduler: true,
		Runners: []NodeRunner{{
			Name: "mail", Queues: []string{"mail", "default"}, ExecutorClass: "cpu", Concurrency: 8, InFlight: 2,
		}},
		Kinds: []string{"mail.send", "report.build"},
	}, fresh, "every field")
	stopped := nodeByID(t, withStopped, f["stopped"])
	require.NotNil(t, stopped.StoppedAt)
	assert.True(t, runStatsNow.Add(-time.Hour).Equal(*stopped.StoppedAt))
	assert.False(t, stopped.Stale, "a stopped node is never stale")
	draining := nodeByID(t, live, f["draining"])
	require.NotNil(t, draining.DrainRequestedAt)
	assert.True(t, runStatsNow.Add(-2*time.Minute).Equal(*draining.DrainRequestedAt))
}

// seedLimitFixture writes two rules, and the jobs of two keys of the one.
func seedLimitFixture(t testing.TB, db Executor, now time.Time) {
	t.Helper()
	ctx := fixedClockCtx(now)
	require.NoError(t, DeclareLimits(ctx, db, map[string]LimitRule{"customer": {Rate: 1, Interval: time.Hour}, "mail-api": {MaxConcurrent: 4}}))
	require.NoError(t, SetKeyLimit(ctx, db, "customer", "b", &LimitRule{MaxConcurrent: 2}))
	insertUnderLimit(t, db, 3, LimitKey{Name: "customer", Key: "a"}, StateHeld, HoldLimit)
	insertUnderLimit(t, db, 1, LimitKey{Name: "customer", Key: "b"}, StateRunning, "")
	mustExec(t, withSQLiteTimes(db), `INSERT INTO job_keys (name, key, next_at, updated_at) VALUES ('customer', 'a', $1, $2)`,
		now.Add(time.Minute), now)
}

// checkLimitReads pins ListLimits and ListLimitKeys on a fixed clock, which says whether the next start of
// a key is still to come.
func checkLimitReads(t *testing.T, db Executor) {
	t.Helper()
	seedLimitFixture(t, db, runStatsNow)
	ctx, at := fixedClockCtx(runStatsNow), runStatsNow.UTC()
	hourly, four, two := LimitRule{Rate: 1, Interval: time.Hour}, LimitRule{MaxConcurrent: 4}, LimitRule{MaxConcurrent: 2}
	limits, err := ListLimits(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, []LimitInfo{
		{Name: "customer", Rule: hourly, Source: LimitSourceDeclared, Declared: &hourly, KeyOverrides: 1, UpdatedAt: &at},
		{Name: "mail-api", Rule: four, Source: LimitSourceDeclared, Declared: &four, UpdatedAt: &at},
	}, limits)
	keys, err := ListLimitKeys(ctx, db, LimitKeysParams{Name: "customer"})
	require.NoError(t, err)
	next := at.Add(time.Minute)
	assert.Equal(t, LimitKeysPage{Items: []LimitKeyInfo{
		{Key: "a", Rule: hourly, Source: LimitSourceDeclared, Held: JobCount{N: 3}, NextStart: &next, UpdatedAt: &at},
		{Key: "b", Rule: two, Source: LimitSourceKeyOverride, InUse: JobCount{N: 1}, UpdatedAt: &at},
	}}, keys)
	own, err := ListLimitKeys(ctx, db, LimitKeysParams{Name: "customer", Overridden: true})
	require.NoError(t, err)
	assert.Equal(t, LimitKeysPage{Items: keys.Items[1:]}, own)
	for _, want := range append(keys.Items, LimitKeyInfo{Key: "", Rule: hourly, Source: LimitSourceDeclared, UpdatedAt: &at}) {
		got, err := GetLimitKey(ctx, db, LimitKey{Name: "customer", Key: want.Key})
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	keys, err = ListLimitKeys(fixedClockCtx(next), db, LimitKeysParams{Name: "customer"})
	require.NoError(t, err)
	assert.Nil(t, keys.Items[0].NextStart, "its time has come")

	// A next start that a slower rule left is not waited for.
	for rule, want := range map[LimitRule]time.Duration{
		{Rate: 1, Interval: 30 * time.Second}: 32 * time.Second,
		{Rate: 10, Interval: time.Second}:     2100 * time.Millisecond,
		{Rate: 1, Interval: time.Minute}:      time.Minute, // which it is no later than
	} {
		require.NoError(t, SetLimit(ctx, db, "customer", &rule))
		keys, err = ListLimitKeys(ctx, db, LimitKeysParams{Name: "customer"})
		require.NoError(t, err)
		require.NotNil(t, keys.Items[0].NextStart)
		assert.Equal(t, want, keys.Items[0].NextStart.Sub(at), "%v", rule)
	}
	require.NoError(t, SetLimit(ctx, db, "customer", nil))
}

// seedQueueSamples writes queue samples around [from, from+20m): two in the
// first five minutes, one in the third, one at the window's end and one before
// it, and one of another queue.
func seedQueueSamples(t testing.TB, db Executor, from time.Time) {
	t.Helper()
	insertQueueSampleRows(t, db, []jobQueueSampleRow{
		{Queue: "hist-q", SampledAt: from.Add(-time.Minute), Ready: 99},
		{Queue: "hist-q", SampledAt: from, Ready: 3, OldestReadyMs: 1000},
		{Queue: "hist-q", SampledAt: from.Add(2 * time.Minute), Ready: 7, Running: 1, OldestReadyMs: 500},
		{Queue: "hist-q", SampledAt: from.Add(11 * time.Minute), ScheduledAhead: 2, Running: 4, Paused: 1, Held: 5},
		{Queue: "hist-q", SampledAt: from.Add(20 * time.Minute), Ready: 50},
		{Queue: "other-q", SampledAt: from.Add(time.Minute), Ready: 40},
	}...)
}

// checkQueueHistoryReads pins QueueDepthHistory: each bucket's maxima over
// the queue's samples in [From, To), empty buckets included.
func checkQueueHistoryReads(t *testing.T, db Executor) {
	t.Helper()
	from := rollupBase.Add(time.Hour)
	seedQueueSamples(t, db, from)
	points, err := QueueDepthHistory(fixedClockCtx(from.Add(time.Hour)), db, QueueHistoryParams{
		Queue: "hist-q", From: from, To: from.Add(20 * time.Minute), Step: 5 * time.Minute,
	})
	require.NoError(t, err)
	for i := range points {
		points[i].Start = points[i].Start.UTC()
	}
	assert.Equal(t, []QueueDepthPoint{
		{Start: from, Samples: 2, Ready: 7, Running: 1, OldestReadyAge: time.Second},
		{Start: from.Add(5 * time.Minute)},
		{Start: from.Add(10 * time.Minute), Samples: 1, ScheduledAhead: 2, Running: 4, Paused: 1, Held: 5},
		{Start: from.Add(15 * time.Minute)},
	}, points)
}

// runLogFixture is the run-log fixture: the run whose lines it wrote.
type runLogFixture struct {
	runID, jobID string
}

// seedRunLogFixture writes five lines of one run at five levels, and a line of
// another run.
func seedRunLogFixture(t testing.TB, db Executor, now time.Time) runLogFixture {
	t.Helper()
	f := runLogFixture{runID: ids.NewID(), jobID: mintIDAt(now.Add(-time.Hour))}
	line := func(runID string, seq int64, level slog.Level, msg, attrs string) jobRunLogRow {
		return jobRunLogRow{
			RunID: runID, Seq: seq, JobID: f.jobID, LoggedAt: now.Add(time.Duration(seq) * time.Second),
			Level: int64(level), Message: msg, Attrs: jsonText(attrs),
		}
	}
	insertRunLogRows(t, db,
		line(f.runID, 1, slog.LevelDebug, "starting", `{}`),
		line(f.runID, 2, slog.LevelInfo, "fetched", `{"n": 3}`),
		line(f.runID, 3, slog.LevelWarn, "slow upstream", `{"http": {"status": 429}}`),
		line(f.runID, 4, slog.LevelError, "gave up", `{"err": "timeout", "attempt": 2}`),
		line(f.runID, 5, slog.LevelInfo+2, "done", `{}`),
		line(ids.NewID(), 1, slog.LevelInfo, "another run", `{}`),
	)
	return f
}

// insertRunLogRows inserts rows into job_run_logs, every column written.
func insertRunLogRows(t testing.TB, ex Executor, rows ...jobRunLogRow) {
	t.Helper()
	for _, r := range rows {
		mustExec(t, ex, `INSERT INTO job_run_logs (`+runLogColumns+`) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			r.RunID, r.Seq, r.JobID, r.LoggedAt, r.Level, r.Message, r.Attrs)
	}
}

// checkRunLogReads pins ListRunLogs: a run's lines in sequence order, after
// AfterSeq, at or above MinLevel, a page at a time, their attributes compacted
// and an empty set read as nothing.
func checkRunLogReads(t *testing.T, db Executor) {
	t.Helper()
	f := seedRunLogFixture(t, db, runStatsNow)
	ctx := context.Background()
	lines, err := ListRunLogs(ctx, db, f.runID, ListRunLogsParams{})
	require.NoError(t, err)
	for i := range lines {
		lines[i].LoggedAt = lines[i].LoggedAt.UTC()
	}
	at := func(seq int) time.Time { return runStatsNow.Add(time.Duration(seq) * time.Second) }
	assert.Equal(t, []RunLogLine{
		{Seq: 1, LoggedAt: at(1), Level: "DEBUG", Message: "starting"},
		{Seq: 2, LoggedAt: at(2), Level: "INFO", Message: "fetched", Attrs: json.RawMessage(`{"n":3}`)},
		{Seq: 3, LoggedAt: at(3), Level: "WARN", Message: "slow upstream", Attrs: json.RawMessage(`{"http":{"status":429}}`)},
		{Seq: 4, LoggedAt: at(4), Level: "ERROR", Message: "gave up", Attrs: json.RawMessage(`{"err":"timeout","attempt":2}`)},
		{Seq: 5, LoggedAt: at(5), Level: "INFO+2", Message: "done"},
	}, lines)

	seqs := func(p ListRunLogsParams) []int {
		t.Helper()
		lines, err := ListRunLogs(ctx, db, f.runID, p)
		require.NoError(t, err)
		return runLogSeqs(lines)
	}
	warn := slog.LevelWarn
	assert.Equal(t, []int{3, 4, 5}, seqs(ListRunLogsParams{AfterSeq: 2}))
	assert.Equal(t, []int{3, 4}, seqs(ListRunLogsParams{MinLevel: &warn}))
	assert.Equal(t, []int{1, 2}, seqs(ListRunLogsParams{Limit: 2}))
	assert.Equal(t, []int{4}, seqs(ListRunLogsParams{AfterSeq: 3, MinLevel: &warn, Limit: 1}))
	none, err := ListRunLogs(ctx, db, ids.NewID(), ListRunLogsParams{})
	require.NoError(t, err)
	assert.NotNil(t, none)
	assert.Empty(t, none, "a run with no lines")
}

// checkReadsInATransaction pins that each read runs inside the transaction it
// is handed: rows the transaction wrote are read, and gone once it rolls back.
func checkReadsInATransaction(t *testing.T, db Executor) {
	t.Helper()
	ctx := fixedClockCtx(runStatsNow)
	tx := beginTx(t, db)

	seedFeedFixture(t, tx)
	seedHealthJobs(t, tx, runStatsNow, healthJob{state: StateAvailable, due: -time.Minute})
	seedFailure(t, tx, runStatsNow.Add(-time.Minute), 1, "in the transaction", false)
	f := seedAuditFixture(t, tx)
	seedNodeStartsFixture(t, tx)
	seedLimitFixture(t, tx, runStatsNow)
	seedQueueSamples(t, tx, runStatsNow.Add(-time.Hour))
	logs := seedRunLogFixture(t, tx, runStatsNow)

	feed, err := ListRunFinishes(ctx, tx, ListRunFinishesParams{Since: runStatsNow.Add(-time.Hour)})
	require.NoError(t, err)
	assert.NotEmpty(t, feed.Finishes, "ListRunFinishes")
	health, err := SampleQueueHealth(ctx, tx)
	require.NoError(t, err)
	assert.EqualValues(t, 1, health.Ready, "SampleQueueHealth")
	failures, err := RecentFailures(ctx, tx, RecentFailuresParams{})
	require.NoError(t, err)
	assert.Len(t, failures, 2, "RecentFailures: the feed's discarded job and the failure")
	audit, err := ListAudit(ctx, tx, ListAuditParams{TargetType: AuditTargetJob, TargetID: f.target})
	require.NoError(t, err)
	assert.Len(t, audit.Entries, 10, "ListAudit")
	starts, err := ListNodeStarts(ctx, tx, NodeStartsParams{})
	require.NoError(t, err)
	assert.Len(t, starts.Starts, 11, "ListNodeStarts")
	nodes, err := ListNodes(ctx, tx, ListNodesParams{})
	require.NoError(t, err)
	assert.Len(t, nodes, 7, "ListNodes: the starts that have not stopped")
	limits, err := ListLimits(ctx, tx)
	require.NoError(t, err)
	assert.Len(t, limits, 2, "ListLimits")
	keys, err := ListLimitKeys(ctx, tx, LimitKeysParams{Name: "customer"})
	require.NoError(t, err)
	assert.Len(t, keys.Items, 2, "ListLimitKeys")
	history, err := QueueDepthHistory(ctx, tx, QueueHistoryParams{Queue: "hist-q", From: runStatsNow.Add(-time.Hour)})
	require.NoError(t, err)
	samples := 0
	for _, pt := range history {
		samples += pt.Samples
	}
	assert.Equal(t, 4, samples, "QueueDepthHistory")
	lines, err := ListRunLogs(ctx, tx, logs.runID, ListRunLogsParams{})
	require.NoError(t, err)
	assert.Len(t, lines, 5, "ListRunLogs")
	require.NoError(t, tx.Rollback(ctx))

	audit, err = ListAudit(ctx, db, ListAuditParams{})
	require.NoError(t, err)
	assert.Empty(t, audit.Entries, "rolled back")
}

// runStatsReadStatementSuite pins the statements each run and stats read sends,
// by their leading word: every one a SELECT, none in a transaction.
//
//nolint:funlen // one assertion per read
func runStatsReadStatementSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	seedStatsFixture(t, db)
	f := seedFeedFixture(t, db)
	seedHealthJobs(t, db, runStatsNow,
		healthJob{state: StateAvailable, due: -time.Minute}, healthJob{state: StateScheduled, due: time.Minute})
	seedFailure(t, db, runStatsNow.Add(-time.Minute), 2, "ended", false)
	audit := seedAuditFixture(t, db)
	starts := seedNodeStartsFixture(t, db)
	seedLimitFixture(t, db, runStatsNow)
	seedQueueSamples(t, db, runStatsNow.Add(-time.Hour))
	logs := seedRunLogFixture(t, db, runStatsNow)
	ctx := fixedClockCtx(runStatsNow)
	statsCtx := fixedClockCtx(rollupBase.Add(statsFixtureSpan))

	log := &statementLog{}
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		log.mu.Lock()
		log.verbs = append(log.verbs, sqlVerb(query))
		log.mu.Unlock()
		return nil
	}})
	selects := func(n int) []string { return slices.Repeat([]string{"SELECT"}, n) }
	window := StatsParams{From: rollupBase.Add(30 * time.Minute), To: rollupBase.Add(11*time.Hour + 20*time.Minute), MaxRawSpan: -1}

	for _, c := range []struct {
		name string
		call func() error
		want []string
	}{
		{"ListRunFinishes", func() error {
			_, err := ListRunFinishes(ctx, db, ListRunFinishesParams{Since: runStatsNow.Add(-time.Hour)})
			return err
		}, selects(1)},
		{"ListRunFinishes, a first poll", func() error {
			_, err := ListRunFinishes(ctx, db, ListRunFinishesParams{})
			return err
		}, selects(1)},
		{"ListRunFinishes, from a cursor", func() error {
			_, err := ListRunFinishes(ctx, db, ListRunFinishesParams{After: encodeFeedCursor(feedPos{
				At: f.runs[f.order[0]].FinishedAt, RunID: f.order[0],
			})})
			return err
		}, selects(1)},
		{"QueueDepthHistory", func() error {
			_, err := QueueDepthHistory(ctx, db, QueueHistoryParams{Queue: "hist-q", From: runStatsNow.Add(-time.Hour)})
			return err
		}, selects(1)},
		// The progress, the rolled hours, and two statements for each of the
		// raw head and tail: the window's runs and its inserts.
		{"Stats", func() error { _, err := Stats(statsCtx, db, window); return err }, selects(6)},
		{"Stats, by queue", func() error {
			p := window
			p.GroupBy = StatsByQueue
			_, err := Stats(statsCtx, db, p)
			return err
		}, selects(6)},
		// The progress, the rolled hours, and the six raw hours of the tail, two
		// statements each: the head's hour is whole, and rolled.
		{"StatsSeries", func() error {
			_, err := StatsSeries(statsCtx, db, SeriesParams{From: window.From, To: window.To, MaxRawSpan: -1})
			return err
		}, selects(14)},
		// The progress, then the rolled hours unless memoized.
		{"Baselines", func() error { _, err := Baselines(statsCtx, db, 2*time.Hour); return err }, selects(2)},
		{"Baselines, memoized", func() error { _, err := Baselines(statsCtx, db, 2*time.Hour); return err }, selects(1)},
		{"Anomalies", func() error { _, err := Anomalies(statsCtx, db, AnomalyParams{}); return err }, selects(2)},
		{"Anomalies at an hour", func() error {
			_, err := Anomalies(statsCtx, db, AnomalyParams{Hour: rollupBase.Add(5 * time.Hour)})
			return err
		}, selects(1)},
		{"SampleQueueHealth", func() error { _, err := SampleQueueHealth(ctx, db); return err }, append([]string{"WITH"}, selects(3)...)},
		{"RecentFailures", func() error { _, err := RecentFailures(ctx, db, RecentFailuresParams{}); return err }, selects(2)},
		{"ListAudit", func() error {
			_, err := ListAudit(ctx, db, ListAuditParams{TargetType: AuditTargetJob, TargetID: audit.target})
			return err
		}, selects(1)},
		{"ListNodeStarts", func() error {
			_, err := ListNodeStarts(ctx, db, NodeStartsParams{Since: starts.since, Until: starts.until})
			return err
		}, selects(1)},
		{"ListNodes", func() error { _, err := ListNodes(ctx, db, ListNodesParams{}); return err }, selects(1)},
		// The rules, the names that wait, those that run and those with a key in use, and the kinds'.
		{"ListLimits", func() error { _, err := ListLimits(ctx, db); return err }, []string{"WITH", "WITH", "WITH", "WITH", "SELECT"}},
		{"ListLimitKeys", func() error {
			_, err := ListLimitKeys(ctx, db, LimitKeysParams{Name: "customer"})
			return err
		}, []string{"WITH"}},
		{"ListLimitKeys, overridden", func() error {
			_, err := ListLimitKeys(ctx, db, LimitKeysParams{Name: "customer", Overridden: true})
			return err
		}, []string{"WITH"}},
		{"GetLimitKey", func() error { _, err := GetLimitKey(ctx, db, LimitKey{Name: "customer"}); return err }, []string{"WITH"}},
		{"ListRunLogs", func() error { _, err := ListRunLogs(ctx, db, logs.runID, ListRunLogsParams{}); return err }, selects(1)},
	} {
		log.take()
		require.NoError(t, c.call(), c.name)
		assert.Equal(t, c.want, log.take(), c.name)
	}

	// The error groups: the progress, the raw tail's two statements, the rolled
	// hours, one first-sighting probe per group, and the sighting runs' finish
	// times.
	log.take()
	groups, err := ErrorGroups(statsCtx, db, ErrorGroupsParams{
		From: rollupBase.Add(3 * time.Hour), To: rollupBase.Add(11*time.Hour + 20*time.Minute), MaxRawSpan: -1,
	})
	require.NoError(t, err)
	require.NotEmpty(t, groups.Groups)
	assert.Equal(t, selects(4+len(groups.Groups)+1), log.take(), "ErrorGroups")
}

// TestListAuditOrdersByALiteralDirection pins how ListAudit spells its order:
// the validated Order maps to DESC or ASC, with the cursor's comparison to
// match, never to text a caller passed.
func TestListAuditOrdersByALiteralDirection(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	f := seedAuditFixture(t, db)
	sqls, session := recordPoolStatements(t, db)
	for _, c := range []struct {
		order       AuditOrder
		orderBy, op string
	}{
		{AuditNewest, "ORDER BY created_at DESC, id DESC", "created_at <"},
		{AuditOldest, "ORDER BY created_at ASC, id ASC", "created_at >"},
	} {
		first, err := ListAudit(context.Background(), session, ListAuditParams{
			TargetType: AuditTargetJob, TargetID: f.target, Order: c.order, Limit: 2,
		})
		require.NoError(t, err)
		_, err = ListAudit(context.Background(), session, ListAuditParams{
			TargetType: AuditTargetJob, TargetID: f.target, Order: c.order, Limit: 2, Cursor: first.NextCursor,
		})
		require.NoError(t, err)
		require.Len(t, *sqls, 2)
		for _, sql := range *sqls {
			assert.Contains(t, normalizeSQL(sql), c.orderBy, "%s", c.order)
		}
		assert.Contains(t, normalizeSQL((*sqls)[1]), c.op, "the cursor reads past the page in the same direction")
		*sqls = nil
	}
}
