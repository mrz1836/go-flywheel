package core

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/datatypes"
	"gorm.io/gorm"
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
func seedFinishedJob(t testing.TB, db *gorm.DB, kind string, state JobState, at time.Time) finishedJob {
	t.Helper()
	j := finishedJob{ID: mintIDAt(at.Add(-time.Minute)), RunID: models.NewID()}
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
	require.NoError(t, db.Exec(fmt.Sprintf(finishLogInsert, "job_runs", " AND id = ?"), j.RunID).Error)
	require.NoError(t, db.Create(&jobRunLogRow{
		RunID: j.RunID, Seq: 1, JobID: j.ID, LoggedAt: at, Message: "done", Attrs: datatypes.JSON(`{}`),
	}).Error)
	return j
}

// finishedJobRows counts what is left of j: its job row (soft-deleted or not),
// its runs, its run's finish-log entries and its log lines.
func finishedJobRows(t testing.TB, db *gorm.DB, j finishedJob) [4]int64 {
	t.Helper()
	var out [4]int64
	for i, q := range []string{
		`SELECT count(*) FROM jobs WHERE id = ?`,
		`SELECT count(*) FROM job_runs WHERE job_id = ?`,
		`SELECT count(*) FROM job_run_finishes WHERE run_id = ?`,
		`SELECT count(*) FROM job_run_logs WHERE job_id = ?`,
	} {
		arg := j.ID
		if i == 2 {
			arg = j.RunID
		}
		require.NoError(t, db.Raw(q, arg).Scan(&out[i]).Error)
	}
	return out
}

// seedOldTerminalJobs writes n succeeded jobs finalized at at, with no runs, in
// batches: a capped count's fixture.
func seedOldTerminalJobs(t testing.TB, db *gorm.DB, n int, at time.Time) {
	t.Helper()
	rows := make([]jobRow, n)
	for i := range rows {
		rows[i] = jobRow{
			ID: mintIDAt(at.Add(-time.Hour)), Kind: "maint.bulk", Queue: defaultQueue, State: string(StateSucceeded),
			Attempt: 1, MaxAttempts: 1, CreatedAt: at, UpdatedAt: at, ScheduledAt: at, FinalizedAt: &at,
			Args: datatypes.JSON(`{}`), Tags: datatypes.JSON(`[]`), Metadata: datatypes.JSON(`{}`), Priority: defaultPriority,
		}
	}
	require.NoError(t, db.CreateInBatches(rows, 500).Error)
}

// progressRow reads job_stats_progress's one row.
func progressRow(t testing.TB, db *gorm.DB) jobStatsProgressRow {
	t.Helper()
	var rows []jobStatsProgressRow
	require.NoError(t, db.Find(&rows).Error)
	require.Len(t, rows, 1, "job_stats_progress holds one row")
	return rows[0]
}

// hourErrorGroups reads the stored error groups of the hour h, in key order.
func hourErrorGroups(t testing.TB, db *gorm.DB, h time.Time) []jobErrorGroupHourlyRow {
	t.Helper()
	var rows []jobErrorGroupHourlyRow
	require.NoError(t, db.Where("bucket_start_unix = ?", h.Unix()).Order("kind, fingerprint").Find(&rows).Error)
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
		live := models.NewID()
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
		require.NoError(t, db.Unscoped().Model(&jobRow{}).Count(&left).Error)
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
		seedOldTerminalJobs(t, db, DefaultCountCap+1, base)
		if db.Name() == "postgres" {
			require.NoError(t, db.Exec(`ANALYZE jobs`).Error)
		}

		rows, err := RetentionStatus(fixedClockCtx(base.Add(48*time.Hour)), db, 24*time.Hour, nil)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		assert.True(t, rows[0].Due.Capped)
		assert.EqualValues(t, DefaultCountCap, rows[0].Due.N)
		if db.Name() == "postgres" {
			assert.GreaterOrEqual(t, rows[0].Due.Estimate, int64(DefaultCountCap+1))
		} else {
			assert.Zero(t, rows[0].Due.Estimate, "SQLite has no estimate")
		}
	})

	t.Run("re-rolling an hour replaces its rows: a vanished group and error group go", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		h := hourAt(maintenanceBase(), 0)
		gone := failedRun("maint.report", h.Add(20*time.Minute))
		gone.ID = models.NewID()
		seedHistory(t, db, []histRun{okRun("maint.mail", h.Add(10*time.Minute), 100), gone})
		ctx := fixedClockCtx(h.Add(3 * time.Hour))
		_, err := rollupHour(ctx, db, h, h.Add(2*time.Hour), false, coverageStep{})
		require.NoError(t, err)
		require.Len(t, hourStatsRows(t, db, h), 5, "two groups, two per-kind totals, the hour's total")
		require.Len(t, hourErrorGroups(t, db, h), 1)

		// The failed run's history is gone, and a second run of the other kind
		// arrived: the hour's recompute has one group.
		require.NoError(t, db.Exec(`DELETE FROM job_run_finishes WHERE run_id = ?`, gone.ID).Error)
		require.NoError(t, db.Exec(`DELETE FROM job_runs WHERE id = ?`, gone.ID).Error)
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
		require.NoError(t, db.Create(&[]jobStatsHourlyRow{
			rollupRowAt(earliest.Add(-2*time.Hour), "maint.mail"), rollupRowAt(earliest.Add(-time.Hour), "maint.mail"),
			rollupRowAt(earliest, "maint.mail"),
		}).Error)
		require.NoError(t, db.Create(&[]jobErrorGroupHourlyRow{
			{BucketStartUnix: earliest.Add(-time.Hour).Unix(), Kind: "maint.mail", Fingerprint: "f1", RolledAt: now},
			{BucketStartUnix: earliest.Unix(), Kind: "maint.mail", Fingerprint: "f1", RolledAt: now},
		}).Error)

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
		legacy.ID, legacy.Legacy = models.NewID(), true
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
		require.NoError(t, db.Create(&[]jobQueueSampleRow{old, kept}).Error)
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
		if normalizeSQL(query) == "SELECT sqlite_version()" {
			return nil
		}
		log.mu.Lock()
		log.verbs = append(log.verbs, sqlVerb(query))
		log.mu.Unlock()
		return nil
	}})
	pg := db.Name() == "postgres"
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
		backfill = []string{"SELECT", "SELECT"}
	}
	assert.Equal(t, backfill, log.take(), "a backfill with nothing to log: the probe (on SQLite, the normalize read first)")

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
	assert.Equal(t, []string{"SELECT", "SELECT", "SELECT", "SELECT", "INSERT", "DELETE"}, log.take(),
		"a sample: QueueDepths' four reads, the insert, the prune")

	if pg {
		return
	}
	run := models.NewID()
	require.NoError(t, db.Exec(`INSERT INTO job_runs (id, job_id, attempt, executor_class, executor_id, started_at, `+
		`finished_at, outcome, created_at) VALUES (?, ?, 1, '', 'count', ?, ?, 'success', ?)`, run, models.NewID(),
		"2026-10-05 09:00:00+09:00", "2026-10-05 09:00:01+09:00", "2026-10-05 09:00:00+09:00").Error)
	log.take()
	changed, err := NormalizeRunTimestamps(ctx, db)
	require.NoError(t, err)
	require.EqualValues(t, 1, changed)
	assert.Equal(t, []string{"SELECT", "BEGIN", "UPDATE", "COMMIT", "SELECT"}, log.take(),
		"NormalizeRunTimestamps: a batch's read and its transaction, then the empty read")
}
