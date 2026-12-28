package core

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// interruptedRun is an attempt of kind that a shutdown stopped at finishedAt, and that
// left its job in state: available when it went back for free, and retryable or
// discarded when the interruption spent an attempt.
func interruptedRun(kind string, finishedAt time.Time, state JobState) histRun {
	return histRun{
		Kind: kind, Outcome: OutcomeInterrupted, JobState: state, FinishedAt: finishedAt,
		DurationMs: 40_000, WaitMs: 10, CostMicros: 5,
	}
}

// TestRollupCountsInterruptedRuns runs the suite on SQLite.
func TestRollupCountsInterruptedRuns(t *testing.T) {
	t.Parallel()
	interruptedRunsSuite(t, sqliteOpener)
}

// interruptedRunsSuite proves an attempt that a shutdown interrupted counts as an attempt
// and as interrupted, and as no failure: it is in no other outcome, no retry and no error
// group, and it raises no anomaly. Each number is read raw and again from the rollup.
func interruptedRunsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	h := hourAt(rollupBase, 0)
	at := func(minute int) time.Time { return h.Add(time.Duration(minute) * time.Minute) }

	// read rolls the hour up after the first check, and runs each check on both reads.
	read := func(t *testing.T, db *testDB, check func(served string, res StatsResult)) {
		t.Helper()
		window := StatsParams{From: h, To: h.Add(time.Hour)}
		raw, err := Stats(context.Background(), db, window)
		require.NoError(t, err)
		require.Positive(t, raw.Coverage.RawSpan)
		check("raw", raw)
		rollupAll(t, db, h.Add(2*time.Hour))
		rolled, err := Stats(context.Background(), db, window)
		require.NoError(t, err)
		require.Zero(t, rolled.Coverage.RawSpan)
		check("rolled up", rolled)
	}

	t.Run("beside every other outcome", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		late := interruptedRun("export", at(9), StateAvailable) // it finished after the sweep took its job
		late.Superseded = true
		cancelled := interruptedRun("export", at(10), "") // it finished after a cancel took its job
		cancelled.Superseded = true
		seedHistory(t, db, []histRun{
			okRun("export", at(1), 100), okRun("export", at(2), 200),
			{Kind: "export", Outcome: OutcomeError, JobState: StateRetryable, FinishedAt: at(3), DurationMs: 20, WaitMs: 10},
			interruptedRun("export", at(4), StateAvailable), interruptedRun("export", at(5), StateAvailable),
			interruptedRun("export", at(6), StateRetryable),
			okRun("other", at(7), 100),
			late, cancelled,
		})

		read(t, db, func(served string, res StatsResult) {
			k := mustKind(t, res, "export")
			assert.EqualValues(t, 7, k.Attempts, "%s: every attempt but the one that lost its claim to a cancel", served)
			assert.Equal(t, OutcomeCounts{Success: 2, Error: 1, Interrupted: 3, Crashed: 1}, k.Outcomes,
				"%s: the one the sweep took stays the crash it was", served)
			assert.EqualValues(t, 1, k.Superseded, served)
			assert.Zero(t, k.Discarded, served)
			assert.EqualValues(t, 2, k.Retries, "%s: the error and the crash", served)
			assert.InDelta(t, 1, k.SuccessRate, 1e-9, "%s: no job failed", served)
			assert.EqualValues(t, 2, k.Duration.Count, "%s: the durations are the successful attempts'", served)
			assert.EqualValues(t, 7, k.QueueWait.Count, "%s: each waited for a worker", served)
			assert.EqualValues(t, 15, k.CostMicros, "%s: and what it cost is counted", served)
			assert.EqualValues(t, 3, res.Total.Outcomes.Interrupted, served)
			assert.EqualValues(t, 8, res.Total.Attempts, served)
		})

		counts := map[[2]string]int64{}
		for _, r := range hourStatsRows(t, db, h) {
			counts[[2]string{r.Kind, r.Queue}] = r.Interrupted
		}
		assert.Equal(t, map[[2]string]int64{
			{"export", defaultQueue}: 3, {"export", statsTotalKey}: 3,
			{"other", defaultQueue}: 0, {"other", statsTotalKey}: 0,
			{statsTotalKey, statsTotalKey}: 3,
		}, counts, "every class of row counts them")

		points, err := StatsSeries(context.Background(), db, SeriesParams{From: h, To: h.Add(time.Hour)})
		require.NoError(t, err)
		require.Len(t, points, 1)
		assert.EqualValues(t, 3, points[0].Stats.Outcomes.Interrupted)
	})

	t.Run("in no error group", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		run := interruptedRun("export", at(1), StateAvailable)
		run.ErrorMessage = "jobs: attempt interrupted by a shutdown: signal: killed"
		seedHistory(t, db, []histRun{run, failedRun("export", at(2))})
		read(t, db, func(served string, _ StatsResult) {
			groups, err := ErrorGroups(context.Background(), db, ErrorGroupsParams{From: h, To: h.Add(time.Hour)})
			require.NoError(t, err)
			require.Len(t, groups.Groups, 1, served)
			assert.EqualValues(t, 1, groups.Groups[0].Failures, served)
			assert.Equal(t, "the invoice was rejected", groups.Groups[0].SampleMessage, served)
		})
	})

	t.Run("that ended its job", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		failed := func(kind string, minute int) histRun {
			return histRun{Kind: kind, Outcome: OutcomeError, JobState: StateRetryable, FinishedAt: at(minute), DurationMs: 20, WaitMs: 10}
		}
		seedHistory(t, db, []histRun{
			interruptedRun("alone", at(1), StateDiscarded),
			failed("beside retries", 2), failed("beside retries", 3), interruptedRun("beside retries", at(4), StateDiscarded),
		})
		read(t, db, func(served string, res StatsResult) {
			alone, beside := mustKind(t, res, "alone"), mustKind(t, res, "beside retries")
			assert.Equal(t, OutcomeCounts{Interrupted: 1}, alone.Outcomes, served)
			assert.EqualValues(t, 1, alone.Discarded, "%s: its job is lost, whatever ended it", served)
			assert.Zero(t, alone.SuccessRate, served)
			assert.Zero(t, alone.Retries, "%s: never below zero", served)
			assert.EqualValues(t, 1, beside.Discarded, served)
			assert.EqualValues(t, 1, beside.Retries, "%s: one too low, as the field's comment says", served)
		})
	})

	t.Run("raising no anomaly", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		const hours = 12
		var runs []histRun
		for i := range hours {
			hour := hourAt(rollupBase, i)
			for _, kind := range []string{"interrupted", "failing"} {
				for m := range 5 {
					runs = append(runs, okRun(kind, hour.Add(time.Duration(m)*time.Minute), 100))
				}
			}
			if i < hours-3 {
				continue
			}
			for m := range 20 { // a deploy, or an incident, in each of the last three hours
				finished := hour.Add(time.Duration(10+m) * time.Minute)
				runs = append(runs, interruptedRun("interrupted", finished, StateAvailable), discardRun("failing", finished))
			}
		}
		seedHistory(t, db, runs)
		rollupAll(t, db, hourAt(rollupBase, hours).Add(10*time.Minute))

		got, err := Anomalies(context.Background(), db, AnomalyParams{
			Hour: hourAt(rollupBase, hours-1), Thresholds: AnomalyThresholds{MinSamples: 5, MinBaselineSamples: 10, MinBaselineJobs: 10},
		})
		require.NoError(t, err)
		require.Len(t, got, 1, "as many failures raise one, and as many interruptions none: %+v", got)
		assert.Equal(t, "failing", got[0].Kind)
		assert.Equal(t, SignalFailureSpike, got[0].Signal)
	})
}

// beforeInterruptions is how many schema files the release before the count of interrupted
// attempts carried.
const beforeInterruptions = 4

func TestUpgradeCountsNoInterruptionsBefore(t *testing.T) {
	t.Parallel()
	interruptedUpgradeSuite(t, newBareSQLite(t), MigrateOpts{})
}

// interruptedUpgradeSuite migrates a database the Migrate of the release before the count
// built, holding an hour that release rolled up, and has that release roll up another one
// after it. Neither hour counts any.
func interruptedUpgradeSuite(t *testing.T, db Executor, opts MigrateOpts) {
	t.Helper()
	installReleaseByMigrate(t, db, beforeInterruptions)
	version, err := SchemaVersion(t.Context(), db)
	require.NoError(t, err)
	require.Equal(t, beforeInterruptions, version, "that release's schema version")
	// roll writes a row as that release does: it names no column for them.
	roll := func(bucket int64) jobStatsHourlyRow {
		row := statsRowOf(bucket, bucket, nil)
		args := statsHourlyArgs([]jobStatsHourlyRow{row})
		mustExec(t, withSQLiteTimes(db), `INSERT INTO job_stats_hourly (`+strings.TrimSuffix(statsHourlyColumns, ", interrupted")+
			`) VALUES (`+placeholderList(len(args)-1)+`)`, args[:len(args)-1]...)
		row.Interrupted, row.RolledAt = 0, time.Time{}
		return row
	}
	want := []jobStatsHourlyRow{roll(3600)}

	require.NoError(t, MigrateWithOptions(t.Context(), db, opts), "the upgrade")
	version, err = SchemaVersion(t.Context(), db)
	require.NoError(t, err)
	files, err := schemaFiles(dialectOf(db))
	require.NoError(t, err)
	assert.Equal(t, len(files), version)
	assertNoSchemaOrIndexDrift(t, db)

	want = append(want, roll(7200))
	got := statsRows(t, db)
	require.Len(t, got, 2)
	for i := range want {
		assert.JSONEq(t, string(want[i].DurHist), string(got[i].DurHist))
		assert.JSONEq(t, string(want[i].WaitHist), string(got[i].WaitHist))
		got[i].DurHist, got[i].WaitHist = want[i].DurHist, want[i].WaitHist
	}
	assert.Equal(t, want, got, "what was counted stays, and the new count is zero")
}
