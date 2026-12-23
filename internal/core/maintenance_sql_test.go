package core

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file pin what the maintenance statements do with the rows:
// retention's batches and the jobs, runs, finish entries and log lines they
// delete; the retention status read; the control history's prune; the hourly
// rollup's replace of an hour, its coverage progress and its prune; the
// backfill of the finish log; and queue sampling. Each runs on SQLite here and
// on PostgreSQL, with text and with uuid ids, in maintenance_sql_pg_test.go.

func TestMaintenanceStatements(t *testing.T) {
	t.Parallel()
	maintenanceSQLSuite(t, sqliteOpener)
}

func TestMaintenanceStatementCounts(t *testing.T) {
	t.Parallel()
	maintenanceStatementSuite(t, sqliteOpener)
}

func TestRollupUpsertColumns(t *testing.T) {
	t.Parallel()
	rollupUpsertSuite(t, sqliteOpener)
}

// TestRollupWritesAnHourOfManyGroups holds the rollup to an hour whose rows
// bind more values than one statement takes; see rollupManyGroupsSuite.
func TestRollupWritesAnHourOfManyGroups(t *testing.T) {
	t.Parallel()
	rollupManyGroupsSuite(t, sqliteOpener)
}

// rollupManyGroupsSuite proves an hour with more groups than one statement can
// bind still rolls up, whole and in its one transaction: an outage whose
// messages differ job by job gives the hour one error group a failure, and many
// kinds give it many stats rows. A rollup that can't write an hour stops there
// for good, and the retention that waits for it stops with it.
func rollupManyGroupsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const failures = 7000 // past both dialects' limit, at ten values an error group
	for _, tc := range []struct {
		name, kind string
		// statsRows is the hour's rows: one per kind and queue, one per kind, the total.
		statsRows int64
	}{
		{name: "one kind", kind: "'mail'", statsRows: 3},
		{name: "a kind a failure", kind: "'kind-' || g", statsRows: 2*failures + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			ctx := context.Background()
			hour := maintenanceBase()
			mustExec(t, db, `INSERT INTO job_runs (id, job_id, attempt, kind, queue, executor_id, started_at, finished_at, `+
				`outcome, error_class, error_message, error_fingerprint, superseded, created_at) `+
				`WITH RECURSIVE n(g) AS (SELECT 1 UNION ALL SELECT g + 1 FROM n WHERE g < `+strconv.Itoa(failures)+`) `+
				`SELECT 'run-' || g, 'job', g, `+tc.kind+`, 'q', 'x', '2026-01-01', '2026-01-01', 'error', 'transient', `+
				`'no account ' || g, 'fp-' || g, false, '2026-01-01' FROM n`)
			at := hour.Add(time.Minute)
			mustExec(t, withSQLiteTimes(db), `UPDATE job_runs SET started_at = $1, finished_at = $2, created_at = $3`, at, at, at)
			mustExec(t, db, fmt.Sprintf(finishLogInsert, "job_runs", ""))

			var commits int
			hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if sqlVerb(query) == "COMMIT" {
					commits++
				}
				return nil
			}})
			_, err := rollupHour(ctx, db, hour, hour.Add(2*time.Hour), false, coverageStep{})
			require.NoError(t, err)
			assert.Equal(t, 1, commits, "the hour is replaced in one transaction")
			assert.EqualValues(t, failures, countRows(t, db, "job_error_groups_hourly"), "every failure's group is stored")
			assert.Equal(t, tc.statsRows, countRows(t, db, "job_stats_hourly"))
			assert.EqualValues(t, failures, countRows(t, db,
				"job_error_groups_hourly WHERE first_run_id = 'run-' || substr(fingerprint, 4) AND failures = 1"),
				"each row holds its own group's values")
		})
	}
}

// maintenanceBase is the whole UTC hour the suite's fixtures are placed around.
func maintenanceBase() time.Time {
	return time.Date(2026, 10, 5, 0, 0, 0, 0, time.UTC)
}

// finishedJob is one terminal job seedFinishedJob wrote, with its one run.
type finishedJob struct {
	ID, RunID string
}

// seedFinishedJob writes a terminal job of kind in state, finalized at at, with
// one finished run, the run's finish-log entry and one captured log line: what
// a retention pass deletes. Every id is minted, so it fits a uuid schema too.
func seedFinishedJob(t testing.TB, db Executor, kind string, state JobState, at time.Time) finishedJob {
	t.Helper()
	j := finishedJob{ID: mintIDAt(at.Add(-time.Minute)), RunID: ids.NewID()}
	outcome := OutcomeSuccess
	switch state {
	case StateDiscarded:
		outcome = OutcomeError
	case StateCancelled:
		outcome = OutcomeCancelled
	}
	seedJob(t, db, jobRow{
		ID: j.ID, Kind: kind, Queue: defaultQueue, State: string(state), Attempt: 1, MaxAttempts: 1,
		CreatedAt: at.Add(-time.Minute), UpdatedAt: at, ScheduledAt: at.Add(-time.Minute), FinalizedAt: &at,
	})
	seedRun(t, db, jobRunRow{
		ID: j.RunID, JobID: j.ID, Attempt: 1, Kind: kind, Queue: defaultQueue, ExecutorID: "maintenance",
		StartedAt: at.Add(-time.Second), FinishedAt: &at, Outcome: string(outcome), CreatedAt: at.Add(-time.Second),
	})
	_, err := db.Exec(context.Background(), fmt.Sprintf(finishLogInsert, "job_runs", " AND id = $1"), j.RunID)
	require.NoError(t, err)
	require.NoError(t, insertRowStructs(context.Background(), db, "job_run_logs", jobRunLogRow{
		RunID: j.RunID, Seq: 1, JobID: j.ID, LoggedAt: at, Message: "done", Attrs: jsonText(`{}`),
	}))
	return j
}

// finishedJobRows counts what is left of j: its job row (soft-deleted or not),
// its runs, its run's finish-log entries and its log lines.
func finishedJobRows(t testing.TB, db Executor, j finishedJob) [4]int64 {
	t.Helper()
	var out [4]int64
	for i, q := range []string{
		`SELECT count(*) FROM jobs WHERE id = $1`,
		`SELECT count(*) FROM job_runs WHERE job_id = $1`,
		`SELECT count(*) FROM job_run_finishes WHERE run_id = $1`,
		`SELECT count(*) FROM job_run_logs WHERE job_id = $1`,
	} {
		arg := j.ID
		if i == 2 {
			arg = j.RunID
		}
		require.NoError(t, db.QueryRow(context.Background(), q, arg).Scan(&out[i]))
	}
	return out
}

// seedOldTerminalJobs writes n succeeded jobs finalized at at, with no runs, in
// batches of 500 rows a statement: a capped count's fixture.
func seedOldTerminalJobs(t testing.TB, db Executor, n int, at time.Time) {
	t.Helper()
	rows := make([]jobRow, n)
	for i := range rows {
		rows[i] = jobRow{
			ID: mintIDAt(at.Add(-time.Hour)), Kind: "maint.bulk", Queue: defaultQueue, State: string(StateSucceeded),
			Attempt: 1, MaxAttempts: 1, CreatedAt: at, UpdatedAt: at, ScheduledAt: at, FinalizedAt: &at,
			Args: jsonText(`{}`), Tags: jsonText(`[]`), Metadata: jsonText(`{}`), Priority: defaultPriority,
		}
	}
	cols := len(jobRowArgs(&jobRow{}))
	for start := 0; start < len(rows); start += 500 {
		batch := rows[start:min(start+500, len(rows))]
		var b strings.Builder
		b.WriteString(`INSERT INTO jobs (` + allJobColumns + `) VALUES `)
		writeValueRows(&b, len(batch), cols)
		args := make([]any, 0, len(batch)*cols)
		for i := range batch {
			args = append(args, jobRowArgs(&batch[i])...)
		}
		_, err := withSQLiteTimes(db).Exec(context.Background(), b.String(), args...)
		require.NoError(t, err)
	}
}

// progressRow reads job_stats_progress's one row.
func progressRow(t testing.TB, db Executor) jobStatsProgressRow {
	t.Helper()
	rows, err := queryRowStructs[jobStatsProgressRow](context.Background(), db,
		`SELECT `+strings.Join(rowStructColumns[jobStatsProgressRow](), ", ")+` FROM job_stats_progress`)
	require.NoError(t, err)
	require.Len(t, rows, 1, "job_stats_progress holds one row")
	return rows[0]
}

// hourErrorGroups reads the stored error groups of the hour h, in key order.
func hourErrorGroups(t testing.TB, db Executor, h time.Time) []jobErrorGroupHourlyRow {
	t.Helper()
	rows, err := queryRowStructs[jobErrorGroupHourlyRow](context.Background(), db,
		`SELECT `+strings.Join(rowStructColumns[jobErrorGroupHourlyRow](), ", ")+
			` FROM job_error_groups_hourly WHERE bucket_start_unix = $1 ORDER BY kind, fingerprint`, h.Unix())
	require.NoError(t, err)
	return rows
}

// rollupRowAt is a stored rollup row of the hour h for kind, with empty
// histograms, for a prune to find.
func rollupRowAt(h time.Time, kind string) jobStatsHourlyRow {
	return jobStatsHourlyRow{
		BucketStartUnix: h.Unix(), Kind: kind, Queue: defaultQueue, Attempts: 1, Success: 1,
		DurHist: newHistogram().marshal(), WaitHist: newHistogram().marshal(), HistVersion: histVersion,
		RolledAt: h.Add(time.Hour),
	}
}

// failedRun is a failed run of kind at finishedAt that discarded its job, with
// an error class and message, so its hour has an error group.
func failedRun(kind string, finishedAt time.Time) histRun {
	r := discardRun(kind, finishedAt)
	r.ErrorClass, r.ErrorMessage = ErrorPermanent, "the invoice was rejected"
	return r
}

// maintenanceSQLSuite pins the maintenance statements on open's database.
//
//nolint:gocognit,gocyclo,maintidx // one subtest per statement family, each self-contained
func maintenanceSQLSuite(t *testing.T, open dbOpener) {
	t.Helper()

	t.Run("retention hard-deletes a soft-deleted finished job with its runs, finish entries and log lines", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		base := maintenanceBase()
		old := seedFinishedJob(t, db, "maint.mail", StateSucceeded, base)
		retired := seedFinishedJob(t, db, "maint.mail", StateDiscarded, base.Add(time.Minute))
		softDeleteJob(t, db, retired.ID)
		recent := seedFinishedJob(t, db, "maint.mail", StateSucceeded, base.Add(48*time.Hour))
		live := ids.NewID()
		seedJob(t, db, jobRow{ID: live, Kind: "maint.mail", State: string(StateRunning), Attempt: 1, ScheduledAt: base})

		n, err := DeleteFinishedJobsWithOptions(context.Background(), db, base.Add(24*time.Hour), RetentionOpts{})
		require.NoError(t, err)
		assert.EqualValues(t, 2, n, "the finished job and the soft-deleted one")
		assert.Equal(t, [4]int64{}, finishedJobRows(t, db, old), "the job, its run, finish entry and log line are gone")
		assert.Equal(t, [4]int64{}, finishedJobRows(t, db, retired), "the soft-deleted job goes too, hard")
		assert.Equal(t, [4]int64{1, 1, 1, 1}, finishedJobRows(t, db, recent), "a job newer than the cutoff stays whole")
		assert.Equal(t, string(StateRunning), jobState(t, db, live), "a live job is not retention's")
	})

	t.Run("MaxBatches stops where it says, and the next pass resumes", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		base := maintenanceBase()
		jobs := make([]finishedJob, 5)
		for i := range jobs {
			// Minted a millisecond apart, so the id walk takes them in this order.
			jobs[i] = seedFinishedJob(t, db, "maint.mail", StateSucceeded, base.Add(time.Duration(i)*time.Millisecond))
		}
		ctx := context.Background()
		cutoff := base.Add(time.Hour)

		n, err := DeleteFinishedJobsWithOptions(ctx, db, cutoff, RetentionOpts{BatchSize: 2, MaxBatches: 2})
		require.NoError(t, err)
		assert.EqualValues(t, 4, n, "two batches of two")
		for i, j := range jobs {
			want := int64(0)
			if i == 4 {
				want = 1
			}
			assert.Equal(t, want, finishedJobRows(t, db, j)[0], "job %d", i)
		}
		n, err = DeleteFinishedJobsWithOptions(ctx, db, cutoff, RetentionOpts{BatchSize: 2, MaxBatches: 2})
		require.NoError(t, err)
		assert.EqualValues(t, 1, n, "the next pass takes the rest")
		n, err = DeleteFinishedJobsWithOptions(ctx, db, cutoff, RetentionOpts{BatchSize: 2, MaxBatches: 2})
		require.NoError(t, err)
		assert.Zero(t, n)
	})

	t.Run("the most specific rule decides each job's cutoff", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		now := maintenanceBase().Add(2000 * time.Hour)
		ago := func(h int) time.Time { return now.Add(-time.Duration(h) * time.Hour) }
		rules := []RetentionRule{
			{State: StateDiscarded, MaxAge: 100 * time.Hour},
			{Kind: "maint.mail", MaxAge: 10 * time.Hour},
			{Kind: "maint.mail", State: StateDiscarded, MaxAge: time.Hour},
		}
		due := []finishedJob{
			seedFinishedJob(t, db, "maint.mail", StateDiscarded, ago(2)),
			seedFinishedJob(t, db, "maint.mail", StateSucceeded, ago(11)),
			seedFinishedJob(t, db, "maint.report", StateDiscarded, ago(101)),
			seedFinishedJob(t, db, "maint.report", StateSucceeded, ago(1001)),
		}
		kept := []finishedJob{
			seedFinishedJob(t, db, "maint.mail", StateSucceeded, ago(2)),
			seedFinishedJob(t, db, "maint.report", StateDiscarded, ago(50)),
			seedFinishedJob(t, db, "maint.report", StateSucceeded, ago(500)),
		}

		n, err := DeleteFinishedJobsWithOptions(fixedClockCtx(now), db, ago(1000), RetentionOpts{Rules: rules})
		require.NoError(t, err)
		assert.EqualValues(t, len(due), n)
		for i, j := range due {
			assert.Zero(t, finishedJobRows(t, db, j)[0], "due job %d", i)
		}
		for i, j := range kept {
			assert.EqualValues(t, 1, finishedJobRows(t, db, j)[0], "kept job %d", i)
		}
	})

	t.Run("HoldForStatsRollup deletes nothing while nothing is covered, then holds at the watermark", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		base := maintenanceBase()
		var runs []histRun
		for i := range 6 {
			runs = append(runs, okRun("maint.mail", hourAt(base, i).Add(10*time.Minute), 100))
		}
		seedHistory(t, db, runs)
		now := hourAt(base, 10)
		ctx := fixedClockCtx(now)
		hold := RetentionOpts{HoldForStatsRollup: true}

		n, err := DeleteFinishedJobsWithOptions(ctx, db, now, hold)
		require.NoError(t, err)
		assert.Zero(t, n, "nothing is covered, so nothing may go")

		_, err = RebuildStats(ctx, db, RebuildOpts{From: hourAt(base, 0), To: hourAt(base, 3)})
		require.NoError(t, err)
		n, err = DeleteFinishedJobsWithOptions(ctx, db, now, hold)
		require.NoError(t, err)
		assert.EqualValues(t, 3, n, "the jobs of the three covered hours, and no later one")
		var left int64
		require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM jobs`).Scan(&left))
		assert.EqualValues(t, 3, left)
	})

	t.Run("the control history's prune deletes only older entries, oldest first, in batches", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		cutoff := maintenanceBase().Add(24 * time.Hour)
		var older, newer []string
		for i := range 5 {
			at := cutoff.Add(-time.Duration(5-i) * time.Hour)
			id := mintIDAt(at)
			older = append(older, id)
			seedAuditEntry(t, db, jobAuditRow{
				ID: id, CreatedAt: at, TargetType: string(AuditTargetJob), TargetID: "maint", Action: string(AuditRetried),
			})
		}
		for i := range 2 {
			at := cutoff.Add(time.Duration(i) * time.Hour)
			id := mintIDAt(at)
			newer = append(newer, id)
			seedAuditEntry(t, db, jobAuditRow{
				ID: id, CreatedAt: at, TargetType: string(AuditTargetJob), TargetID: "maint", Action: string(AuditRetried),
			})
		}
		ctx := context.Background()

		n, err := DeleteAuditEntriesWithOptions(ctx, db, cutoff, RetentionOpts{BatchSize: 2, MaxBatches: 1})
		require.NoError(t, err)
		assert.EqualValues(t, 2, n)
		assert.Equal(t, append(append([]string{}, older[2:]...), newer...), remainingAuditIDs(t, db),
			"the two oldest went first")
		n, err = DeleteAuditEntriesWithOptions(ctx, db, cutoff, RetentionOpts{BatchSize: 2})
		require.NoError(t, err)
		assert.EqualValues(t, 3, n)
		assert.Equal(t, newer, remainingAuditIDs(t, db), "an entry at the cutoff or after it stays")
	})

	t.Run("RetentionStatus counts a soft-deleted job as due and reports it as the oldest", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		base := maintenanceBase()
		retired := seedFinishedJob(t, db, "maint.mail", StateDiscarded, base)
		softDeleteJob(t, db, retired.ID)
		seedFinishedJob(t, db, "maint.mail", StateSucceeded, base.Add(time.Hour))
		seedFinishedJob(t, db, "maint.report", StateSucceeded, base.Add(2*time.Hour))
		now := base.Add(100 * time.Hour)
		rules := []RetentionRule{{Kind: "maint.report", MaxAge: time.Hour}}

		rows, err := RetentionStatus(fixedClockCtx(now), db, 24*time.Hour, rules)
		require.NoError(t, err)
		require.Len(t, rows, 2)
		assert.Equal(t, JobCount{N: 1}, rows[0].Due, "the rule's job")
		require.NotNil(t, rows[0].Oldest)
		assert.True(t, base.Add(2*time.Hour).Equal(*rows[0].Oldest))
		assert.Equal(t, JobCount{N: 2}, rows[1].Due, "the default's two, the soft-deleted one included")
		require.NotNil(t, rows[1].Oldest)
		assert.True(t, base.Equal(*rows[1].Oldest), "the soft-deleted job is the oldest")
		assert.Equal(t, time.UTC, rows[1].Oldest.Location())
	})

	t.Run("RetentionStatus caps its count, with the planner's estimate on PostgreSQL", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		base := maintenanceBase()
		// Half again the cap, so a planner's estimate shows above the floor of
		// cap plus one the count raises it to.
		seedOldTerminalJobs(t, db, DefaultCountCap*3/2, base)
		if dialectOf(db) == DialectPostgres {
			_, err := db.Exec(context.Background(), `ANALYZE jobs`)
			require.NoError(t, err)
		}

		rows, err := RetentionStatus(fixedClockCtx(base.Add(48*time.Hour)), db, 24*time.Hour, nil)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		assert.True(t, rows[0].Due.Capped)
		assert.EqualValues(t, DefaultCountCap, rows[0].Due.N)
		if dialectOf(db) == DialectPostgres {
			assert.Greater(t, rows[0].Due.Estimate, int64(DefaultCountCap+1), "the planner's estimate, read from EXPLAIN")
		} else {
			assert.Zero(t, rows[0].Due.Estimate, "SQLite has no estimate")
		}
	})

	t.Run("re-rolling an hour replaces its rows: a vanished group and error group go", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		h := hourAt(maintenanceBase(), 0)
		gone := failedRun("maint.report", h.Add(20*time.Minute))
		gone.ID = ids.NewID()
		seedHistory(t, db, []histRun{okRun("maint.mail", h.Add(10*time.Minute), 100), gone})
		ctx := fixedClockCtx(h.Add(3 * time.Hour))
		_, err := rollupHour(ctx, db, h, h.Add(2*time.Hour), false, coverageStep{})
		require.NoError(t, err)
		require.Len(t, hourStatsRows(t, db, h), 5, "two groups, two per-kind totals, the hour's total")
		require.Len(t, hourErrorGroups(t, db, h), 1)

		// The failed run's history is gone, and a second run of the other kind
		// arrived: the hour's recompute has one group.
		_, err = db.Exec(ctx, `DELETE FROM job_run_finishes WHERE run_id = $1`, gone.ID)
		require.NoError(t, err)
		_, err = db.Exec(ctx, `DELETE FROM job_runs WHERE id = $1`, gone.ID)
		require.NoError(t, err)
		seedHistory(t, db, []histRun{okRun("maint.mail", h.Add(30*time.Minute), 300)})
		n, err := rollupHour(ctx, db, h, h.Add(2*time.Hour), false, coverageStep{})
		require.NoError(t, err)
		assert.Equal(t, 1, n)
		rows := hourStatsRows(t, db, h)
		require.Len(t, rows, 3, "the vanished group and its kind's total are gone")
		for _, r := range rows {
			assert.NotEqual(t, "maint.report", r.Kind)
			assert.EqualValues(t, 2, r.Attempts, "%s/%s counts both runs", r.Kind, r.Queue)
			assert.EqualValues(t, 300, r.DurMaxMs)
		}
		assert.Empty(t, hourErrorGroups(t, db, h), "and so is its error group")
	})

	t.Run("creating the progress row twice leaves the first", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		h := hourAt(maintenanceBase(), 0)
		first := h.Add(90 * time.Minute)
		ctx := context.Background()
		require.NoError(t, ensureStatsProgress(ctx, db, h, first))
		require.NoError(t, ensureStatsProgress(ctx, db, h.Add(5*time.Hour), first.Add(time.Hour)))

		row := progressRow(t, db)
		assert.Equal(t, statsProgressID, row.ID)
		assert.Equal(t, h.Unix(), row.CoveredFromUnix)
		assert.Equal(t, h.Unix(), row.CoveredToUnix)
		assert.Equal(t, h.Unix(), row.RetainFromUnix)
		assert.EqualValues(t, 1, row.Version)
		assert.True(t, first.Equal(row.UpdatedAt), "updated_at is the first call's, %s", row.UpdatedAt)
	})

	t.Run("raising the retention boundary moves the version only when an edge moves", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		h := hourAt(maintenanceBase(), 0)
		ctx := context.Background()
		p, err := advanceStatsFloor(ctx, db, h, h.Add(time.Hour))
		require.NoError(t, err)
		require.NoError(t, markCovered(ctx, db, stepUp(h, h.Add(3*time.Hour)), h.Add(2*time.Hour)))
		before := progressRow(t, db)

		again, err := advanceStatsFloor(ctx, db, h, h.Add(4*time.Hour))
		require.NoError(t, err)
		assert.Equal(t, before.Version, again.Version, "nothing changed, so the version stays")
		assert.Equal(t, before, progressRow(t, db), "and the row is not written")
		assert.Greater(t, again.Version, p.Version, "the step that covered hours moved it")

		raised, err := advanceStatsFloor(ctx, db, h.Add(time.Hour), h.Add(5*time.Hour))
		require.NoError(t, err)
		assert.Equal(t, before.Version+1, raised.Version, "raising the lower edge moves it")
		assert.True(t, h.Add(time.Hour).Equal(raised.From))
		assert.True(t, h.Add(3*time.Hour).Equal(raised.To))
		assert.True(t, h.Add(time.Hour).Equal(raised.RetainFrom))
	})

	t.Run("the rollup prunes both tables by key range and reports the count", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		now := hourAt(maintenanceBase(), 100).Add(30 * time.Minute)
		cfg := rollupConfig{grace: defaultStatsRollupGrace, maxHours: 24, retention: 48 * time.Hour}
		earliest := floorHour(now.Add(-cfg.retention))
		require.NoError(t, insertRowStructs(context.Background(), db, "job_stats_hourly",
			rollupRowAt(earliest.Add(-2*time.Hour), "maint.mail"), rollupRowAt(earliest.Add(-time.Hour), "maint.mail"),
			rollupRowAt(earliest, "maint.mail"),
		))
		require.NoError(t, insertRowStructs(context.Background(), db, "job_error_groups_hourly",
			jobErrorGroupHourlyRow{BucketStartUnix: earliest.Add(-time.Hour).Unix(), Kind: "maint.mail", Fingerprint: "f1", RolledAt: now},
			jobErrorGroupHourlyRow{BucketStartUnix: earliest.Unix(), Kind: "maint.mail", Fingerprint: "f1", RolledAt: now},
		))

		res, err := rollupPass(fixedClockCtx(now), db, now, cfg)
		require.NoError(t, err)
		assert.EqualValues(t, 3, res.Pruned, "two stats rows and one error group below the boundary")
		assert.Len(t, hourStatsRows(t, db, earliest), 1, "the boundary hour stays")
		assert.Len(t, hourErrorGroups(t, db, earliest), 1)
		assert.Empty(t, hourStatsRows(t, db, earliest.Add(-time.Hour)))
		assert.Empty(t, hourErrorGroups(t, db, earliest.Add(-time.Hour)))
	})

	t.Run("the backfill logs a legacy run once", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		h := hourAt(maintenanceBase(), 0)
		legacy := okRun("maint.mail", h.Add(10*time.Minute), 100)
		legacy.ID, legacy.Legacy = ids.NewID(), true
		writeHistory(t, db, []histRun{legacy, okRun("maint.mail", h.Add(20*time.Minute), 100)})
		require.Empty(t, finishEntries(t, db, legacy.ID))
		ctx := context.Background()

		n, err := BackfillRunFinishes(ctx, db)
		require.NoError(t, err)
		assert.EqualValues(t, 1, n)
		entries := finishEntries(t, db, legacy.ID)
		require.Len(t, entries, 1)
		assert.True(t, h.Add(10*time.Minute).Equal(entries[0].FinishedAt))
		n, err = BackfillRunFinishes(ctx, db)
		require.NoError(t, err)
		assert.Zero(t, n, "a second backfill has nothing to log")
		assert.Len(t, finishEntries(t, db, legacy.ID), 1)
	})

	t.Run("two samples at one instant keep one row per queue, and the prune keeps the retention", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		at := hourAt(maintenanceBase(), 10)
		for _, queue := range []string{"maint.a", "maint.b"} {
			_, err := Enqueue(fixedClockCtx(at.Add(-time.Minute)), NewClient(db), "maint.kind", []byte(`{}`),
				InsertOpts{Queue: queue})
			require.NoError(t, err)
		}
		old := jobQueueSampleRow{Queue: "maint.a", SampledAt: at.Add(-25 * time.Hour), Ready: 9}
		kept := jobQueueSampleRow{Queue: "maint.a", SampledAt: at.Add(-23 * time.Hour), Ready: 8}
		require.NoError(t, insertRowStructs(context.Background(), db, "job_queue_samples", old, kept))
		s := newSchedulerCfg(t, SchedulerConfig{
			DB: db, Client: NewClient(db), Driver: driverForTest(t, db), QueueSampleInterval: time.Minute,
			QueueSampleRetention: 24 * time.Hour,
		})

		require.NoError(t, s.sampleQueues(fixedClockCtx(at)))
		require.NoError(t, s.sampleQueues(fixedClockCtx(at)))
		assert.Equal(t, []jobQueueSampleRow{
			{Queue: "maint.a", SampledAt: kept.SampledAt, Ready: 8},
			{Queue: "maint.a", SampledAt: at, Ready: 1, OldestReadyMs: time.Minute.Milliseconds()},
			{Queue: "maint.b", SampledAt: at, Ready: 1, OldestReadyMs: time.Minute.Milliseconds()},
		}, queueSampleRows(t, db), "one row per queue at the instant; the sample past the retention pruned")
	})
}

// maintenanceStatementSuite pins the statements each maintenance call sends,
// by their leading word, transactions included.
//
//nolint:funlen // one sequence of calls, each with the statements it sends
func maintenanceStatementSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	log := &statementLog{}
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		log.mu.Lock()
		log.verbs = append(log.verbs, sqlVerb(query))
		log.mu.Unlock()
		return nil
	}})
	pg := dialectOf(db) == DialectPostgres
	tx := func(stmts ...string) []string { return append(append([]string{"BEGIN"}, stmts...), "COMMIT") }
	lock := func() []string {
		if pg {
			return []string{"SELECT"}
		}
		return nil
	}
	cat := func(parts ...[]string) []string {
		var out []string
		for _, p := range parts {
			out = append(out, p...)
		}
		return out
	}
	base := maintenanceBase()
	h := hourAt(base, 0)
	seedHistory(t, db, []histRun{okRun("count.mail", h.Add(10*time.Minute), 100), failedRun("count.mail", h.Add(20*time.Minute))})
	now := hourAt(base, 3).Add(10 * time.Minute)
	ctx := fixedClockCtx(now)
	cfg := rollupConfig{grace: defaultStatsRollupGrace, maxHours: 24, retention: 24 * time.Hour}
	// An hour's roll: the window and its enqueue counts, then the replace.
	roll := cat([]string{"SELECT", "SELECT"}, tx(cat(lock(), []string{"DELETE", "INSERT", "DELETE", "INSERT", "UPDATE"})...))
	log.take()

	_, err := rollupPass(ctx, db, now, cfg)
	require.NoError(t, err)
	assert.Equal(t, cat(
		[]string{"SELECT", "INSERT", "UPDATE", "SELECT"},
		[]string{"SELECT", "SELECT"}, roll, []string{"SELECT", "SELECT", "UPDATE"},
		[]string{"SELECT", "DELETE", "DELETE"},
	), log.take(), "a first pass: the progress row, the walk forward, the hour's roll, the progress read and the prune")
	_, err = rollupPass(ctx, db, now, cfg)
	require.NoError(t, err)
	assert.Equal(t, []string{"SELECT", "SELECT", "DELETE", "DELETE"}, log.take(),
		"a caught-up pass: the progress read, the read after, and the prune")

	_, err = rollupHour(ctx, db, h, now, true, coverageStep{})
	require.NoError(t, err)
	assert.Equal(t, cat([]string{"SELECT", "SELECT"}, tx(cat(lock(), []string{"SELECT", "DELETE", "INSERT", "DELETE", "INSERT", "UPDATE"})...)),
		log.take(), "a guarded roll: the stored total is read inside the replace")
	_, err = RebuildStats(ctx, db, RebuildOpts{From: h, To: h.Add(time.Hour)})
	require.NoError(t, err)
	assert.Equal(t, cat([]string{"INSERT", "SELECT"}, []string{"SELECT", "SELECT"},
		tx(cat(lock(), []string{"SELECT", "DELETE", "INSERT", "DELETE", "INSERT", "UPDATE"})...), []string{"SELECT"}),
		log.take(), "RebuildStats of a covered hour: the progress row, its read, the guarded roll, the read after")
	_, err = BackfillRunFinishes(ctx, db)
	require.NoError(t, err)
	backfill := []string{"SELECT"}
	if !pg {
		backfill = []string{"SELECT", "SELECT", "SELECT"}
	}
	assert.Equal(t, backfill, log.take(), "a backfill with nothing to log: the probe (on SQLite, after the two reads of NormalizeRunTimestamps)")

	for range 2 {
		seedFinishedJob(t, db, "count.mail", StateSucceeded, base.Add(-time.Hour))
	}
	log.take()
	n, err := DeleteFinishedJobsWithOptions(ctx, db, base, RetentionOpts{BatchSize: 2})
	require.NoError(t, err)
	require.EqualValues(t, 2, n)
	assert.Equal(t, cat(tx("SELECT", "SELECT", "DELETE", "DELETE", "DELETE", "DELETE"), tx("SELECT")), log.take(),
		"a retention batch: the ids, the runs' finish keys, the four deletes; then the empty batch")

	for i := range 2 {
		seedAuditEntry(t, db, jobAuditRow{
			ID: mintIDAt(base.Add(time.Duration(i) * time.Second)), CreatedAt: base.Add(time.Duration(i) * time.Second),
			TargetType: string(AuditTargetJob), TargetID: "count", Action: string(AuditRetried),
		})
	}
	log.take()
	n, err = DeleteAuditEntriesWithOptions(ctx, db, base.Add(time.Hour), RetentionOpts{BatchSize: 5})
	require.NoError(t, err)
	require.EqualValues(t, 2, n)
	assert.Equal(t, tx("SELECT", "DELETE"), log.take(), "an audit batch that leaves nothing to select")

	_, err = RetentionStatus(ctx, db, time.Hour, []RetentionRule{{State: StateDiscarded, MaxAge: 2 * time.Hour}})
	require.NoError(t, err)
	assert.Equal(t, []string{"SELECT", "SELECT", "SELECT", "SELECT", "SELECT", "SELECT", "SELECT"}, log.take(),
		"RetentionStatus: the progress read; the rule's oldest and count; the default's three oldest and count")

	_, err = Enqueue(ctx, NewClient(db), "count.kind", []byte(`{}`), InsertOpts{})
	require.NoError(t, err)
	s := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), Driver: driverForTest(t, db), QueueSampleInterval: time.Minute,
	})
	log.take()
	require.NoError(t, s.sampleQueues(ctx))
	assert.Equal(t, cat([]string{"SELECT", "SELECT", "SELECT", "SELECT"}, tx("INSERT", "DELETE")), log.take(),
		"a sample: QueueDepths' four reads, then the insert and the prune in one transaction")

	if pg {
		return
	}
	run := ids.NewID()
	_, err = db.Exec(context.Background(), `INSERT INTO job_runs (id, job_id, attempt, executor_class, executor_id, `+
		`started_at, finished_at, outcome, created_at) VALUES ($1, $2, 1, '', 'count', $3, $4, 'success', $5)`, run, ids.NewID(),
		"2026-10-05 09:00:00+09:00", "2026-10-05 09:00:01+09:00", "2026-10-05 09:00:00+09:00")
	require.NoError(t, err)
	log.take()
	changed, err := NormalizeRunTimestamps(ctx, db)
	require.NoError(t, err)
	require.EqualValues(t, 1, changed)
	assert.Equal(t, []string{"SELECT", "SELECT", "SELECT", "BEGIN", "UPDATE", "COMMIT"}, log.take(),
		"NormalizeRunTimestamps: the tables' columns, the probe, then a short batch's read and its transaction")
}

// statsRowOf is a job_stats_hourly row of bucket whose every column outside the
// key is set, each to its own value derived from v, so an upsert that left one
// out would show.
func statsRowOf(bucket, v int64, slowest *string) jobStatsHourlyRow {
	return jobStatsHourlyRow{
		BucketStartUnix: bucket, Kind: "upsert.kind", Queue: defaultQueue,
		Attempts: v + 1, Success: v + 2, Error: v + 3, Timeout: v + 4, Snooze: v + 5, Cancelled: v + 6, Crashed: v + 7,
		Superseded: v + 8, Discarded: v + 9, Enqueued: v + 10, DurCount: v + 11, DurSumMs: v + 12, DurMaxMs: v + 13,
		DurP50Ms: v + 14, DurP95Ms: v + 15, DurP99Ms: v + 16, DurHist: jsonText(fmt.Sprintf(`[[1,%d]]`, v)),
		SlowestRunID: slowest, WaitCount: v + 17, WaitSumMs: v + 18, WaitMaxMs: v + 19, WaitP95Ms: v + 20,
		WaitHist: jsonText(fmt.Sprintf(`[[2,%d]]`, v)), CostMicrosSum: v + 21, HistVersion: int(v + 22),
		RolledAt: maintenanceBase().Add(time.Duration(v) * time.Minute),
	}
}

// errorGroupRowOf is statsRowOf for job_error_groups_hourly.
func errorGroupRowOf(bucket, v int64, first, last *string) jobErrorGroupHourlyRow {
	return jobErrorGroupHourlyRow{
		BucketStartUnix: bucket, Kind: "upsert.kind", Fingerprint: "fp",
		ErrorClass: fmt.Sprintf("class-%d", v), Failures: v + 1, Discarded: v + 2, FirstRunID: first, LastRunID: last,
		SampleMessage: fmt.Sprintf("message %d", v), RolledAt: maintenanceBase().Add(time.Duration(v) * time.Minute),
	}
}

// rollupColumns reads every column of table's row in bucket by name, the
// columns as the database's catalog lists them, the key's bucket left out.
func rollupColumns(t *testing.T, db Executor, table string, bucket int64) map[string]any {
	t.Helper()
	ctx := context.Background()
	tables, err := readTableColumns(ctx, db, []string{table})
	require.NoError(t, err)
	cols := tables[table].Columns
	names := make([]string, len(cols))
	vals := make([]any, len(cols))
	dest := make([]any, len(cols))
	for i, c := range cols {
		names[i], dest[i] = c.Name, &vals[i]
	}
	require.NoError(t, db.QueryRow(ctx, `SELECT `+strings.Join(names, ", ")+` FROM `+table+
		` WHERE bucket_start_unix = $1 LIMIT 1`, bucket).Scan(dest...))
	row := make(map[string]any, len(cols))
	for i, name := range names {
		row[name] = vals[i]
	}
	delete(row, "bucket_start_unix")
	return row
}

// rollupUpsertSuite holds the rollup's upserts to their tables: each names the
// table's primary key and then every other column, binds one value for each,
// and on a key stored already overwrites every column but the key, exactly as
// an upsert of every column of the row does (upsertRowStructs).
//
//nolint:gocognit // two subtests, each over both rollup tables
func rollupUpsertSuite(t *testing.T, open dbOpener) {
	t.Helper()

	t.Run("each upsert names its table's key, then every other column, with one value for each", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		tables, err := readTableColumns(context.Background(), db, []string{statsHourlyTable.name, errorGroupHourlyTable.name})
		require.NoError(t, err)
		for _, c := range []struct {
			table  rollupTable
			perRow int
		}{
			{statsHourlyTable, len(statsHourlyArgs(make([]jobStatsHourlyRow, 1)))},
			{errorGroupHourlyTable, len(errorGroupHourlyArgs(make([]jobErrorGroupHourlyRow, 1)))},
		} {
			got, ok := tables[c.table.name]
			require.True(t, ok, c.table.name)
			assert.Equal(t, got.PrimaryKey, c.table.key, "%s: the conflict target is the primary key", c.table.name)
			var rest []string
			for _, col := range got.Columns {
				if !slices.Contains(got.PrimaryKey, col.Name) {
					rest = append(rest, col.Name)
				}
			}
			assert.Equal(t, rest, c.table.updated, "%s: every other column is overwritten, in the table's order", c.table.name)
			assert.Equal(t, len(c.table.key)+len(c.table.updated), c.perRow, "%s: one value per column", c.table.name)
		}
	})

	t.Run("a second upsert of a key overwrites every other column, as an upsert of every column does", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := context.Background()
		first, last := ids.NewID(), ids.NewID()
		const plain, reference = 1_000_000, 2_000_000
		for _, bucket := range []int64{plain, reference} {
			stats := [][]jobStatsHourlyRow{{statsRowOf(bucket, 10, &first)}, {statsRowOf(bucket, 20, nil)}}
			groups := [][]jobErrorGroupHourlyRow{{errorGroupRowOf(bucket, 10, &first, &first)}, {errorGroupRowOf(bucket, 20, nil, &last)}}
			for i := range stats {
				if bucket == plain {
					require.NoError(t, statsHourlyTable.upsert(ctx, db, 1, statsHourlyArgs(stats[i])))
					require.NoError(t, errorGroupHourlyTable.upsert(ctx, db, 1, errorGroupHourlyArgs(groups[i])))
					continue
				}
				require.NoError(t, upsertRowStructs(ctx, db, statsHourlyTable.name, statsHourlyKeyColumns, stats[i]...))
				require.NoError(t, upsertRowStructs(ctx, db, errorGroupHourlyTable.name, errorGroupHourlyKeyColumns, groups[i]...))
			}
		}

		for _, table := range []string{statsHourlyTable.name, errorGroupHourlyTable.name} {
			assert.Equal(t, rollupColumns(t, db, table, reference), rollupColumns(t, db, table, plain),
				"%s: the plain upsert leaves what the reference upsert left", table)
		}
		var stored jobStatsHourlyRow
		require.NoError(t, db.QueryRow(ctx, `SELECT `+strings.Join(rowStructColumns[jobStatsHourlyRow](), ", ")+
			` FROM job_stats_hourly WHERE bucket_start_unix = $1 LIMIT 1`, plain).Scan(rowStructDest(&stored)...))
		want := statsRowOf(plain, 20, nil)
		assert.True(t, want.RolledAt.Equal(stored.RolledAt))
		assert.JSONEq(t, string(want.DurHist), string(stored.DurHist))
		assert.JSONEq(t, string(want.WaitHist), string(stored.WaitHist))
		stored.RolledAt, stored.DurHist, stored.WaitHist = want.RolledAt, want.DurHist, want.WaitHist
		assert.Equal(t, want, stored, "every column took the second upsert's value, slowest_run_id's NULL included")
		var group jobErrorGroupHourlyRow
		require.NoError(t, db.QueryRow(ctx, `SELECT `+strings.Join(rowStructColumns[jobErrorGroupHourlyRow](), ", ")+
			` FROM job_error_groups_hourly WHERE bucket_start_unix = $1 LIMIT 1`, plain).Scan(rowStructDest(&group)...))
		wantGroup := errorGroupRowOf(plain, 20, nil, &last)
		assert.True(t, wantGroup.RolledAt.Equal(group.RolledAt))
		group.RolledAt = wantGroup.RolledAt
		assert.Equal(t, wantGroup, group)
	})
}

// The primary keys of the two rollup tables, which the reference upsert
// (upsertRowStructs) conflicts on.
var (
	statsHourlyKeyColumns      = []string{"bucket_start_unix", "kind", "queue"}
	errorGroupHourlyKeyColumns = []string{"bucket_start_unix", "kind", "fingerprint"}
)

// rowStructColumns are the columns a row struct's fields hold, in field order:
// each field's name in snake case (fieldColumnName), which is how the
// tables name their columns. They follow the struct, so
// a field added to a row is a column these helpers read and write with no list
// of their own to update.
func rowStructColumns[T any]() []string {
	typ := reflect.TypeFor[T]()
	cols := make([]string, typ.NumField())
	for i := range cols {
		cols[i] = fieldColumnName(typ.Field(i).Name)
	}
	return cols
}

// rowStructDest returns where a row selected as rowStructColumns scans to:
// *row's fields, in order.
func rowStructDest(row any) []any {
	v := reflect.ValueOf(row).Elem()
	dest := make([]any, v.NumField())
	for i := range dest {
		dest[i] = v.Field(i).Addr().Interface()
	}
	return dest
}

// rowStructValues returns row's fields in rowStructColumns' order, each bound
// as it is: a nil pointer and an empty jsonText bind as NULL, and a zero value
// as itself.
func rowStructValues(row any) []any {
	v := reflect.ValueOf(row)
	vals := make([]any, v.NumField())
	for i := range vals {
		vals[i] = v.Field(i).Interface()
	}
	return vals
}

// rowStructsInsert returns the INSERT of rows into table, every column of the
// row named, and its values; times bind as the runtime binds them.
func rowStructsInsert[T any](table string, rows []T) (string, []any) {
	cols := rowStructColumns[T]()
	var b strings.Builder
	b.WriteString(`INSERT INTO ` + table + ` (` + strings.Join(cols, ", ") + `) VALUES `)
	writeValueRows(&b, len(rows), len(cols))
	args := make([]any, 0, len(rows)*len(cols))
	for _, row := range rows {
		args = append(args, rowStructValues(row)...)
	}
	return b.String(), args
}

// insertRowStructs inserts rows into table on ex in one statement, every column
// of the row written, zero values included.
func insertRowStructs[T any](ctx context.Context, ex Executor, table string, rows ...T) error {
	query, args := rowStructsInsert(table, rows)
	_, err := withSQLiteTimes(ex).Exec(ctx, query, args...)
	return err
}

// upsertRowStructs is the reference the rollup's own upserts are held to: an
// insert of every column of the row, which on a conflict on key overwrites
// every column with the value the insert carried, the key's columns included,
// each to the value it already holds.
func upsertRowStructs[T any](ctx context.Context, ex Executor, table string, key []string, rows ...T) error {
	query, args := rowStructsInsert(table, rows)
	cols := rowStructColumns[T]()
	set := make([]string, len(cols))
	for i, c := range cols {
		set[i] = c + " = excluded." + c
	}
	query += ` ON CONFLICT (` + strings.Join(key, ", ") + `) DO UPDATE SET ` + strings.Join(set, ", ")
	_, err := withSQLiteTimes(ex).Exec(ctx, query, args...)
	return err
}

// queryRowStructs runs query, which selects rowStructColumns of T, on ex and
// reads every row it returns into a T. It returns nil when there is none.
func queryRowStructs[T any](ctx context.Context, ex Executor, query string, args ...any) ([]T, error) {
	rows, err := ex.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []T
	for rows.Next() {
		var r T
		if err := rows.Scan(rowStructDest(&r)...); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, rows.Close()
}
