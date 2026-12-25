package core

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file pin what the scheduler's own statements do with the
// rows: a periodic definition's insert and update, the tick and its history,
// the schedule controls, the reconcile, the history read, and the kind
// catalog. Each runs on SQLite here and on PostgreSQL, with text and with uuid
// ids, in scheduler_sql_pg_test.go.

func TestSchedulerStatements(t *testing.T) {
	t.Parallel()
	schedulerSQLSuite(t, sqliteOpener)
}

func TestSchedulerStatementCounts(t *testing.T) {
	t.Parallel()
	schedulerStatementSuite(t, sqliteOpener)
}

// periodicClock is the instant the suite's clocks start from: a whole second,
// in a zone other than UTC and the machine's, since a definition's times are
// written in the clock's zone.
func periodicClock() time.Time {
	return time.Date(2026, 4, 6, 10, 15, 30, 0, time.FixedZone("UTC+9", 9*3600))
}

// periodicColumnsBySlug reads every column of slug's job_periodics row by name.
// It reads the row on db's database/sql pool, which names a result's columns.
func periodicColumnsBySlug(t *testing.T, db Executor, slug string) map[string]any {
	t.Helper()
	query := `SELECT * FROM job_periodics WHERE slug = $1 LIMIT 1`
	if dialectOf(db) == DialectSQLite {
		query = rebindQuestion(query)
	}
	rows, err := sqlDBOf(t, db).QueryContext(context.Background(), query, slug)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	require.True(t, rows.Next(), "slug %s has a row", slug)
	cols, err := rows.Columns()
	require.NoError(t, err)
	vals := make([]any, len(cols))
	dest := make([]any, len(cols))
	for i := range vals {
		dest[i] = &vals[i]
	}
	require.NoError(t, rows.Scan(dest...))
	row := make(map[string]any, len(cols))
	for i, col := range cols {
		row[col] = vals[i]
	}
	return row
}

// periodicRowCount counts the job_periodics rows for slug, whatever their state.
func periodicRowCount(t *testing.T, db Executor, slug string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM job_periodics WHERE slug = $1`, slug).Scan(&n))
	return n
}

// setNextRunAt moves slug's cursor to at directly, as an operator's edit would.
func setNextRunAt(t *testing.T, db Executor, slug string, at time.Time) {
	t.Helper()
	mustExec(t, db, `UPDATE job_periodics SET next_run_at = $1 WHERE slug = $2`, at, slug)
}

// concurrentDB is a database two schedulers can write at once: open's, or on
// SQLite a WAL file database, since writers on one in-memory database fail at
// once rather than wait for each other.
func concurrentDB(t *testing.T, open dbOpener) *testDB {
	t.Helper()
	db := open(t)
	if dialectOf(db) == DialectSQLite {
		return newWALFileDB(t)
	}
	return db
}

// refuseUpdatesOf installs a trigger that fails every UPDATE of slug's
// job_periodics row on the database server itself, so a control that writes
// the row fails as a database error would: on PostgreSQL, one that aborts a
// transaction it is not isolated from.
func refuseUpdatesOf(t *testing.T, db Executor, slug string) {
	t.Helper()
	if dialectOf(db) == DialectSQLite {
		mustExec(t, db, `CREATE TRIGGER refuse_periodic_update BEFORE UPDATE ON job_periodics `+
			`WHEN OLD.slug = '`+slug+`' BEGIN SELECT RAISE(ABORT, 'refused'); END`)
		return
	}
	mustExec(t, db, `CREATE FUNCTION refuse_periodic_update() RETURNS trigger LANGUAGE plpgsql `+
		`AS 'BEGIN RAISE EXCEPTION ''refused''; END'`)
	mustExec(t, db, `CREATE TRIGGER refuse_periodic_update BEFORE UPDATE ON job_periodics FOR EACH ROW `+
		`WHEN (OLD.slug = '`+slug+`') EXECUTE FUNCTION refuse_periodic_update()`)
}

// bareWelcomeWorker is describedWorker's kind as a release that declares
// nothing about it registers it: no description, no schema, no example.
type bareWelcomeWorker struct{}

func (bareWelcomeWorker) Kind() string { return "mail.welcome" }

func (bareWelcomeWorker) Work(context.Context, *Job[signupArgs]) (Result, error) {
	return Result{}, nil
}

// registryOf registers workers in a fresh Registry.
func registryOf(register ...func(*Registry)) *Registry {
	reg := NewRegistry()
	for _, r := range register {
		r(reg)
	}
	return reg
}

// schedulerSQLSuite pins the scheduler's statements on open's database.
//
//nolint:gocognit,gocyclo,maintidx // one subtest per statement family, each self-contained
func schedulerSQLSuite(t *testing.T, open dbOpener) {
	t.Helper()

	t.Run("an upsert inserts a definition with its defaults and the clock's times", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		now := periodicClock()
		ctx := clockCtx(context.Background(), clock.NewFixedClock(now))
		spec := PeriodicSpec{Slug: "sql.defaults", Kind: "sql.kind", Every: time.Minute, Active: true}
		require.NoError(t, UpsertPeriodic(ctx, db, spec))

		row := mustPeriodic(t, db, spec.Slug)
		assert.NotEmpty(t, row.ID)
		assert.Equal(t, "sql.kind", row.Kind)
		assert.Equal(t, defaultPeriodicQueue, row.Queue)
		assert.JSONEq(t, `{}`, string(row.ArgsTemplate))
		assert.JSONEq(t, `[]`, string(row.RecentJobs), "the column's default")
		require.NotNil(t, row.IntervalSeconds)
		assert.Equal(t, 60, *row.IntervalSeconds)
		assert.Nil(t, row.CronExpr)
		assertSameInstant(t, now.Add(time.Minute), row.NextRunAt, "the first fire is one interval after now")
		assertSameInstant(t, now, row.CreatedAt, "created_at is the clock's now")
		assertSameInstant(t, now, row.UpdatedAt, "updated_at is the clock's now")
		require.NotNil(t, row.IsActive)
		assert.True(t, *row.IsActive)
		assert.Equal(t, string(PeriodicUpserted), row.Source)
		assert.Nil(t, row.PausedAt)
		assert.Nil(t, row.LastEnqueuedAt)
		assert.Empty(t, row.PausedByType+row.PausedByID+row.PausedReason)

		ref, err := periodicRow(PeriodicSpec{Slug: "sql.reference", Kind: spec.Kind, Every: spec.Every, Active: true},
			PeriodicUpserted, now)
		require.NoError(t, err)
		require.NoError(t, createPeriodic(ctx, db, &ref))
		got, want := periodicColumnsBySlug(t, db, spec.Slug), periodicColumnsBySlug(t, db, "sql.reference")
		require.Len(t, got, len(want))
		for col, w := range want {
			if col == "id" || col == "slug" {
				continue
			}
			assert.Equal(t, w, got[col], "column %s is what a whole-row insert of the row writes", col)
		}
	})

	t.Run("a definition upserted inactive is stored inactive, and a row with no flag takes true", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		now := periodicClock()
		ctx := clockCtx(context.Background(), clock.NewFixedClock(now))
		require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{Slug: "sql.off", Kind: "sql.kind", Every: time.Minute}))
		assert.False(t, periodicIsActive(t, db, "sql.off"), "a false flag is written, not the column's default")

		sixty := 60
		hooked := jobPeriodicRow{Slug: "sql.no-flag", Kind: "sql.kind", NextRunAt: now, IntervalSeconds: &sixty}
		require.NoError(t, createPeriodic(ctx, db, &hooked))
		assert.True(t, periodicIsActive(t, db, "sql.no-flag"), "a whole-row insert of a nil flag writes true")

		_, inserted, err := insertPeriodicRow(ctx, db,
			jobPeriodicRow{Slug: "sql.plain-no-flag", Kind: "sql.kind", NextRunAt: now, IntervalSeconds: &sixty})
		require.NoError(t, err)
		require.True(t, inserted)
		assert.True(t, periodicIsActive(t, db, "sql.plain-no-flag"), "the plain insert of a nil flag writes true")
		_, inserted, err = insertPeriodicRow(ctx, db, jobPeriodicRow{
			Slug: "sql.plain-off", Kind: "sql.kind", NextRunAt: now, IntervalSeconds: &sixty, IsActive: new(false),
		})
		require.NoError(t, err)
		require.True(t, inserted)
		assert.False(t, periodicIsActive(t, db, "sql.plain-off"), "and of a false flag, false")
	})

	t.Run("an invalid definition is refused and writes nothing", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := clockCtx(context.Background(), clock.NewFixedClock(periodicClock()))
		for _, spec := range []PeriodicSpec{
			{Slug: "sql.bad-cron", Kind: "sql.kind", Cron: "not a cron", Active: true},
			{Slug: "sql.both", Kind: "sql.kind", Cron: "* * * * *", Every: time.Minute, Active: true},
			{Slug: "sql.neither", Kind: "sql.kind", Active: true},
		} {
			require.ErrorIs(t, UpsertPeriodic(ctx, db, spec), ErrValidation, spec.Slug)
			assert.Zero(t, periodicRowCount(t, db, spec.Slug), spec.Slug)
		}

		cronExpr, sixty := "* * * * *", 60
		valid := jobPeriodicRow{Slug: "sql.row", Kind: "sql.kind", NextRunAt: periodicClock(), IntervalSeconds: &sixty}
		for _, tc := range []struct {
			field string
			edit  func(*jobPeriodicRow)
		}{
			{"slug", func(r *jobPeriodicRow) { r.Slug = "" }},
			{"kind", func(r *jobPeriodicRow) { r.Kind = "" }},
			{"next_run_at", func(r *jobPeriodicRow) { r.NextRunAt = time.Time{} }},
			{"schedule", func(r *jobPeriodicRow) { r.CronExpr = &cronExpr }},
			{"schedule", func(r *jobPeriodicRow) { r.IntervalSeconds = nil }},
		} {
			row := valid
			tc.edit(&row)
			err := createPeriodic(ctx, db, &row)
			var verr *ValidationError
			require.ErrorAs(t, err, &verr, tc.field)
			assert.Equal(t, tc.field, verr.Field)
		}
		assert.Zero(t, periodicRowCount(t, db, "sql.row"))
	})

	t.Run("two upserts keep one row, and only a cadence change moves the next fire", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		t0 := periodicClock()
		at := pauseClock(t0)
		spec := PeriodicSpec{Slug: "sql.upsert", Kind: "sql.one", Every: time.Minute, Active: true}
		require.NoError(t, UpsertPeriodic(at(0), db, spec))
		n, err := tickingScheduler(t, db).Tick(at(time.Minute))
		require.NoError(t, err)
		require.Equal(t, 1, n)
		require.NoError(t, PausePeriodic(WithActor(at(70*time.Second), scheduleOperator), db, spec.Slug))
		before := mustPeriodic(t, db, spec.Slug)
		require.NotNil(t, before.PausedAt)
		require.Len(t, decodeFires(before.RecentJobs), 1)

		changed := spec
		changed.Kind, changed.Queue, changed.ArgsTemplate = "sql.two", "other", []byte(`{"v":2}`)
		require.NoError(t, UpsertPeriodic(at(90*time.Second), db, changed))
		after := mustPeriodic(t, db, spec.Slug)
		assert.Equal(t, before.ID, after.ID, "the row is updated in place")
		assert.Equal(t, "sql.two", after.Kind)
		assert.Equal(t, "other", after.Queue)
		assert.JSONEq(t, `{"v":2}`, string(after.ArgsTemplate))
		assertSameInstant(t, before.NextRunAt, after.NextRunAt, "an unchanged cadence keeps the next fire")
		assertSameInstant(t, t0.Add(90*time.Second), after.UpdatedAt, "updated_at is the clock's now")
		assertSameInstant(t, before.CreatedAt, after.CreatedAt, "created_at")
		require.NotNil(t, after.PausedAt, "an upsert never lifts a pause")
		assertSameInstant(t, *before.PausedAt, *after.PausedAt, "paused_at")
		assert.Equal(t, scheduleOperator.ID, after.PausedByID)
		assert.JSONEq(t, string(before.RecentJobs), string(after.RecentJobs), "an upsert leaves the history alone")
		require.NotNil(t, after.LastEnqueuedAt)
		assertSameInstant(t, *before.LastEnqueuedAt, *after.LastEnqueuedAt, "last_enqueued_at")

		changed.Every = 2 * time.Minute
		require.NoError(t, UpsertPeriodic(at(100*time.Second), db, changed))
		after = mustPeriodic(t, db, spec.Slug)
		require.NotNil(t, after.IntervalSeconds)
		assert.Equal(t, 120, *after.IntervalSeconds)
		assertSameInstant(t, t0.Add(100*time.Second+2*time.Minute), after.NextRunAt, "a new interval restarts from now")

		changed.Every, changed.Cron = 0, "0 * * * *"
		require.NoError(t, UpsertPeriodic(at(110*time.Second), db, changed))
		after = mustPeriodic(t, db, spec.Slug)
		assert.Nil(t, after.IntervalSeconds)
		require.NotNil(t, after.CronExpr)
		assert.Equal(t, "0 * * * *", *after.CronExpr)
		hourly, err := parseCron("0 * * * *")
		require.NoError(t, err)
		next := hourly.Next(t0.Add(110 * time.Second))
		assertSameInstant(t, next, after.NextRunAt, "a cron takes its next match after now")

		views, err := ListPeriodics(context.Background(), db)
		require.NoError(t, err)
		assert.Len(t, views, 1)
	})

	t.Run("a tick fires only the definitions that are active and not paused", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		t0 := periodicClock()
		at := pauseClock(t0)
		for _, spec := range []PeriodicSpec{
			{Slug: "sql.active", Kind: "sql.active", Every: time.Minute, Active: true},
			{Slug: "sql.inactive", Kind: "sql.inactive", Every: time.Minute},
			{Slug: "sql.paused", Kind: "sql.paused", Every: time.Minute, Active: true},
		} {
			require.NoError(t, UpsertPeriodic(at(0), db, spec))
		}
		require.NoError(t, PausePeriodic(at(0), db, "sql.paused"))

		n, err := tickingScheduler(t, db).Tick(at(time.Minute))
		require.NoError(t, err)
		assert.Equal(t, 1, n)
		assert.EqualValues(t, 1, jobCount(t, db, "sql.active"))
		assert.Zero(t, jobCount(t, db, "sql.inactive"))
		assert.Zero(t, jobCount(t, db, "sql.paused"))
		assertSameInstant(t, t0.Add(2*time.Minute), mustPeriodic(t, db, "sql.active").NextRunAt, "the fired cursor moves")
		for _, slug := range []string{"sql.inactive", "sql.paused"} {
			assertSameInstant(t, t0.Add(time.Minute), mustPeriodic(t, db, slug).NextRunAt, slug+" keeps its cursor")
		}
	})

	t.Run("a tick whose every bucket collided moves the cursor and nothing else", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		t0 := periodicClock()
		at := pauseClock(t0)
		slug := "sql.collide"
		require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{Slug: slug, Kind: "sql.kind", Every: time.Minute, Active: true}))
		s := tickingScheduler(t, db)
		n, err := s.Tick(at(time.Minute))
		require.NoError(t, err)
		require.Equal(t, 1, n)
		setNextRunAt(t, db, slug, t0.Add(time.Minute))
		before := mustPeriodic(t, db, slug)

		n, err = s.Tick(at(90 * time.Second))
		require.NoError(t, err)
		assert.Zero(t, n, "the bucket's job is already enqueued")
		after := mustPeriodic(t, db, slug)
		assertSameInstant(t, t0.Add(2*time.Minute), after.NextRunAt, "the cursor moves past now")
		assertSameInstant(t, t0.Add(90*time.Second), after.UpdatedAt, "updated_at is the tick's now")
		assert.JSONEq(t, string(before.RecentJobs), string(after.RecentJobs), "a collided bucket is not remembered again")
		require.NotNil(t, after.LastEnqueuedAt)
		assertSameInstant(t, *before.LastEnqueuedAt, *after.LastEnqueuedAt, "nothing was enqueued")
		assert.EqualValues(t, 1, jobCount(t, db, "sql.kind"))
	})

	t.Run("two schedulers ticking one due definition enqueue and remember each bucket once", func(t *testing.T) {
		t.Parallel()
		db := concurrentDB(t, open)
		t0 := periodicClock()
		at := pauseClock(t0)
		slug := "sql.race"
		require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{Slug: slug, Kind: "sql.race", Every: time.Minute, Active: true}))
		schedulers := []*Scheduler{tickingScheduler(t, db), tickingScheduler(t, db)}
		ctx := at(3*time.Minute + 30*time.Second)

		var (
			wg       sync.WaitGroup
			start    = make(chan struct{})
			enqueued = make([]int, len(schedulers))
			errs     = make([]error, len(schedulers))
		)
		for i, s := range schedulers {
			wg.Go(func() {
				<-start
				enqueued[i], errs[i] = s.Tick(ctx)
			})
		}
		close(start)
		wg.Wait()
		require.NoError(t, errors.Join(errs...))
		assert.Equal(t, 3, enqueued[0]+enqueued[1], "three buckets were due")
		assert.EqualValues(t, 3, jobCount(t, db, "sql.race"), "one job per bucket")

		row := mustPeriodic(t, db, slug)
		buckets := []time.Time{t0.Add(time.Minute), t0.Add(2 * time.Minute), t0.Add(3 * time.Minute)}
		var remembered []int64
		for _, fire := range decodeFires(row.RecentJobs) {
			remembered = append(remembered, fire.FiredAt.Unix())
			assert.Equal(t, firedJobID(t, db, slug, fire.FiredAt), fire.JobID)
		}
		assert.ElementsMatch(t, []int64{buckets[0].Unix(), buckets[1].Unix(), buckets[2].Unix()}, remembered,
			"each bucket is remembered once")
		assertSameInstant(t, t0.Add(4*time.Minute), row.NextRunAt, "the cursor is past now")
	})

	t.Run("the history reports a soft-deleted job's state and its latest attempt's run", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		t0 := periodicClock()
		at := pauseClock(t0)
		slug := "sql.history"
		require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{Slug: slug, Kind: "sql.kind", Every: time.Minute, Active: true}))
		n, err := tickingScheduler(t, db).Tick(at(3 * time.Minute))
		require.NoError(t, err)
		require.Equal(t, 3, n)
		ran := firedJobID(t, db, slug, t0.Add(time.Minute))
		waiting := firedJobID(t, db, slug, t0.Add(2*time.Minute))
		gone := firedJobID(t, db, slug, t0.Add(3*time.Minute))

		failedAt, succeededAt := t0.Add(4*time.Minute), t0.Add(5*time.Minute)
		for attempt, run := range map[int]struct {
			outcome  RunOutcome
			finished time.Time
		}{1: {OutcomeError, failedAt}, 2: {OutcomeSuccess, succeededAt}} {
			finished := run.finished
			require.NoError(t, createRun(context.Background(), db, &jobRunRow{
				JobID: ran, Attempt: attempt, ExecutorID: "exec-1", Outcome: string(run.outcome),
				StartedAt: finished.Add(-time.Second), FinishedAt: &finished,
			}))
		}
		mustExec(t, db, `UPDATE jobs SET attempt = $1, state = $2, updated_at = $3 WHERE id = $4 AND deleted_at IS NULL`,
			2, string(StateSucceeded), time.Now(), ran)
		softDeleteJob(t, db, ran)
		mustExec(t, db, `DELETE FROM jobs WHERE id = $1`, gone)

		history := mustHistory(t, db, slug)
		require.Len(t, history, 3)
		assert.Equal(t, gone, history[0].JobID, "newest first")
		assert.Empty(t, history[0].State, "a job that is gone has no state")
		assert.Empty(t, history[0].Outcome)
		assert.Equal(t, waiting, history[1].JobID)
		assert.Equal(t, StateAvailable, history[1].State)
		assert.Empty(t, history[1].Outcome, "a job that never ran has no run")
		assert.Nil(t, history[1].FinishedAt)
		assert.Equal(t, ran, history[2].JobID)
		assert.Equal(t, StateSucceeded, history[2].State, "a soft-deleted job keeps its state")
		assert.Equal(t, string(OutcomeSuccess), history[2].Outcome, "the latest attempt's run, not the first")
		require.NotNil(t, history[2].FinishedAt)
		assert.Equal(t, succeededAt.UTC(), *history[2].FinishedAt)
		assert.Equal(t, time.UTC, history[2].FinishedAt.Location())
	})

	t.Run("definitions list by slug and kinds by kind", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := clockCtx(context.Background(), clock.NewFixedClock(periodicClock()))
		for _, slug := range []string{"sql.c", "sql.a", "sql.b"} {
			require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{Slug: slug, Kind: "sql.kind", Every: time.Minute, Active: true}))
		}
		views, err := ListPeriodics(ctx, db)
		require.NoError(t, err)
		slugs := make([]string, len(views))
		for i, v := range views {
			slugs[i] = v.Slug
		}
		assert.Equal(t, []string{"sql.a", "sql.b", "sql.c"}, slugs)

		require.NoError(t, PublishKinds(ctx, db, registryOf(func(r *Registry) { Register(r, plainWorker{}) })))
		require.NoError(t, PublishKinds(ctx, db, registryOf(func(r *Registry) { Register(r, describedWorker{}) })))
		records, err := ListKinds(ctx, db)
		require.NoError(t, err)
		require.Len(t, records, 2)
		assert.Equal(t, "mail.welcome", records[0].Kind, "sorted by kind, not by when it was published")
		assert.Equal(t, "report.daily", records[1].Kind)
	})

	t.Run("a delete removes the row and records one entry", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		at := pauseClock(periodicClock())
		slug := "sql.delete"
		require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{Slug: slug, Kind: "sql.kind", Every: time.Minute, Active: true}))
		require.NoError(t, DeletePeriodic(at(time.Minute), db, slug))
		assert.Zero(t, periodicRowCount(t, db, slug), "the row is gone, not marked")
		rows := auditRows(t, db, slug)
		require.Len(t, rows, 1)
		assert.Equal(t, string(AuditDeleted), rows[0].Action)

		require.ErrorIs(t, DeletePeriodic(at(2*time.Minute), db, slug), ErrPeriodicNotFound)
		assert.Len(t, auditRows(t, db, slug), 1, "a missing definition records nothing")
	})

	t.Run("setting the active flag it already has records no entry", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		t0 := periodicClock()
		at := pauseClock(t0)
		slug := "sql.active-flag"
		require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{Slug: slug, Kind: "sql.kind", Every: time.Minute, Active: true}))
		require.NoError(t, SetPeriodicActive(at(time.Minute), db, slug, true))
		assert.Empty(t, auditRows(t, db, slug))
		row := mustPeriodic(t, db, slug)
		assertSameInstant(t, t0.Add(time.Minute), row.UpdatedAt, "the write still stamps updated_at")
		assertSameInstant(t, t0.Add(time.Minute), row.NextRunAt, "the cursor is untouched")

		require.NoError(t, SetPeriodicActive(at(2*time.Minute), db, slug, false))
		assert.False(t, periodicIsActive(t, db, slug))
		rows := auditRows(t, db, slug)
		require.Len(t, rows, 1)
		assert.Equal(t, string(AuditDeactivated), rows[0].Action)
	})

	t.Run("the reconcile re-creates only the missing definitions", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		t0 := periodicClock()
		at := pauseClock(t0)
		s := declaringScheduler(t, db, &captureHandler{}, 0, declaredSpec("sql.kept"), declaredSpec("sql.gone"))
		require.NoError(t, UpsertPeriodic(at(0), db, declaredSpec("sql.kept")))
		mustExec(t, db, `UPDATE job_periodics SET kind = $1 WHERE slug = $2`, "sql.edited", "sql.kept")

		n, err := s.ReconcilePeriodics(at(time.Minute))
		require.NoError(t, err)
		assert.Equal(t, 1, n)
		assert.Equal(t, "sql.edited", mustPeriodic(t, db, "sql.kept").Kind, "an existing definition is left alone")
		gone := mustPeriodic(t, db, "sql.gone")
		assert.Equal(t, string(PeriodicDeclared), gone.Source)
		assertSameInstant(t, t0.Add(2*time.Minute), gone.NextRunAt, "a re-created definition fires one interval from now")
		assertSameInstant(t, t0.Add(time.Minute), gone.CreatedAt, "created_at")
	})

	t.Run("a control that fails inside a caller's transaction leaves the transaction usable", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		at := pauseClock(periodicClock())
		for _, slug := range []string{"sql.fine", "sql.boom"} {
			require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{Slug: slug, Kind: "sql.kind", Every: time.Minute, Active: true}))
		}
		refuseUpdatesOf(t, db, "sql.boom")

		require.NoError(t, inTx(context.Background(), db, func(tx Executor) error {
			if err := PausePeriodic(at(time.Minute), tx, "sql.fine"); err != nil {
				return err
			}
			if err := PausePeriodic(at(time.Minute), tx, "sql.boom"); err == nil {
				return errors.New("the trigger should have refused the pause")
			}
			if err := ResumePeriodic(at(2*time.Minute), tx, "sql.fine"); err != nil {
				return err
			}
			return SetPeriodicActive(at(2*time.Minute), tx, "sql.fine", false)
		}))
		fine := mustPeriodic(t, db, "sql.fine")
		assert.Nil(t, fine.PausedAt)
		require.NotNil(t, fine.IsActive)
		assert.False(t, *fine.IsActive)
		assert.Len(t, auditRows(t, db, "sql.fine"), 3, "paused, resumed and deactivated")
		assert.Nil(t, mustPeriodic(t, db, "sql.boom").PausedAt)
		assert.Empty(t, auditRows(t, db, "sql.boom"))

		tx, err := db.Begin(context.Background())
		require.NoError(t, err)
		require.NoError(t, PausePeriodic(at(3*time.Minute), tx, "sql.fine"))
		require.NoError(t, DeletePeriodic(at(3*time.Minute), tx, "sql.fine"))
		require.NoError(t, tx.Rollback(context.Background()))
		assert.Nil(t, mustPeriodic(t, db, "sql.fine").PausedAt, "a rolled-back caller keeps nothing")
		assert.Len(t, auditRows(t, db, "sql.fine"), 3)
	})

	t.Run("a republish updates the kind's row in place, its JSON to null and back", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		t1 := time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)
		described := registryOf(func(r *Registry) { Register(r, describedWorker{}) })
		bare := registryOf(func(r *Registry) { Register(r, bareWelcomeWorker{}) })
		publish := func(at time.Time, reg *Registry, publisher string) KindRecord {
			t.Helper()
			require.NoError(t, PublishKindsWithOptions(publishedAt(context.Background(), at), db, reg,
				PublishKindsOpts{Publisher: publisher}))
			records, err := ListKinds(context.Background(), db)
			require.NoError(t, err)
			require.Len(t, records, 1, "one row per kind")
			return records[0]
		}
		nullSchemas := func() int64 {
			var n int64
			require.NoError(t, db.QueryRow(context.Background(),
				`SELECT count(*) FROM job_kinds WHERE args_schema IS NULL AND example_args IS NULL`).Scan(&n))
			return n
		}

		first := publish(t1, described, "p1")
		assert.Equal(t, "Send the welcome email", first.Description)
		require.NotNil(t, first.ArgsSchema)

		second := publish(t1.Add(time.Hour), bare, "p2")
		assert.Empty(t, second.Description)
		assert.Nil(t, second.ArgsSchema)
		assert.Nil(t, second.ExampleArgs)
		assert.False(t, second.ValidatesArgs)
		assert.Zero(t, second.TimeoutMs)
		assert.Equal(t, "p2", second.PublishedBy)
		assertSameInstant(t, t1, second.FirstPublishedAt, "the first publish time is kept")
		assertSameInstant(t, t1.Add(time.Hour), second.PublishedAt, "published_at")
		assert.EqualValues(t, 1, nullSchemas(), "no schema is SQL NULL, not JSON null")

		third := publish(t1.Add(2*time.Hour), described, "p3")
		assert.JSONEq(t, string(first.ArgsSchema), string(third.ArgsSchema))
		assert.JSONEq(t, string(first.ExampleArgs), string(third.ExampleArgs))
		assert.Equal(t, first.TimeoutMs, third.TimeoutMs)
		assertSameInstant(t, t1, third.FirstPublishedAt, "the first publish time is kept")
		assert.Zero(t, nullSchemas())
	})
}

// schedulerStatementSuite pins the statements each scheduler call sends, by
// their leading word, transactions included: one statement for each write that
// needs no transaction, and one transaction for each control and for a fire's
// history.
func schedulerStatementSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	log := &statementLog{}
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		log.mu.Lock()
		log.verbs = append(log.verbs, sqlVerb(query))
		log.mu.Unlock()
		return nil
	}})
	tx := func(stmts ...string) []string { return append(append([]string{"BEGIN"}, stmts...), "COMMIT") }
	t0 := periodicClock()
	at := pauseClock(t0)
	slug := "count.p"
	spec := PeriodicSpec{Slug: slug, Kind: "count.kind", Every: time.Minute, Active: true}

	require.NoError(t, UpsertPeriodic(at(0), db, spec))
	assert.Equal(t, []string{"SELECT", "INSERT"}, log.take(), "UpsertPeriodic of a new slug: the lookup and the insert")
	require.NoError(t, UpsertPeriodic(at(0), db, spec))
	assert.Equal(t, []string{"SELECT", "UPDATE"}, log.take(), "UpsertPeriodic of an existing slug: the lookup and the update")

	s := tickingScheduler(t, db)
	log.take()
	_, err := s.Tick(at(30 * time.Second))
	require.NoError(t, err)
	assert.Equal(t, []string{"SELECT"}, log.take(), "a tick with nothing due")
	_, err = s.Tick(at(time.Minute))
	require.NoError(t, err)
	assert.Equal(t, []string{"SELECT", "INSERT", "BEGIN", "SELECT", "UPDATE", "COMMIT"}, log.take(),
		"a tick that fires: the scan, the job, and the history under the row's lock")
	setNextRunAt(t, db, slug, t0.Add(time.Minute))
	log.take()
	_, err = s.Tick(at(90 * time.Second))
	require.NoError(t, err)
	assert.Equal(t, []string{"SELECT", "INSERT", "UPDATE"}, log.take(),
		"a tick whose every bucket collided: the cursor alone")

	r := declaringScheduler(t, db, &captureHandler{}, 0, declaredSpec("count.r"))
	log.take()
	n, err := r.ReconcilePeriodics(at(0))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	assert.Equal(t, []string{"SELECT", "INSERT"}, log.take(), "a reconcile that re-creates one definition")
	replacement := []PeriodicSpec{declaredSpec("count.n")}
	require.NoError(t, r.ReplacePeriodics(at(0), replacement))
	assert.Equal(t, tx("SELECT", "INSERT", "SELECT", "UPDATE", "INSERT"), log.take(),
		"ReplacePeriodics: the new definition, then the one left out, its flag and the entry")
	require.NoError(t, r.ReplacePeriodicsWithOptions(at(0), replacement, ReplacePeriodicsOpts{Disable: []string{"count.r"}}))
	assert.Equal(t, tx("SELECT", "UPDATE", "SELECT"), log.take(),
		"ReplacePeriodics again: the definition's update, and one that is off already")
	require.NoError(t, DeletePeriodic(at(0), db, "count.n"))
	log.take()

	require.NoError(t, PausePeriodic(at(2*time.Minute), db, slug))
	assert.Equal(t, tx("SELECT", "UPDATE", "INSERT"), log.take(), "PausePeriodic")
	require.NoError(t, PausePeriodic(at(2*time.Minute), db, slug))
	assert.Equal(t, tx("SELECT"), log.take(), "PausePeriodic of a paused definition")
	require.NoError(t, ResumePeriodic(at(3*time.Minute), db, slug))
	assert.Equal(t, tx("SELECT", "UPDATE", "INSERT"), log.take(), "ResumePeriodic")
	require.NoError(t, SetPeriodicActive(at(3*time.Minute), db, slug, true))
	assert.Equal(t, tx("SELECT", "UPDATE"), log.take(), "SetPeriodicActive with the flag it has")
	require.NoError(t, SetPeriodicActive(at(3*time.Minute), db, slug, false))
	assert.Equal(t, tx("SELECT", "UPDATE", "INSERT"), log.take(), "SetPeriodicActive that flips the flag")
	_, err = TriggerPeriodic(at(3*time.Minute), NewClient(db), slug)
	require.NoError(t, err)
	assert.Equal(t, tx("SELECT", "INSERT", "UPDATE", "INSERT"), log.take(),
		"TriggerPeriodic: the lock, the job, the history and the entry")

	mustExec(t, db, `UPDATE jobs SET attempt = 1 WHERE kind = $1`, spec.Kind)
	log.take()
	_, err = PeriodicHistory(at(0), db, slug)
	require.NoError(t, err)
	assert.Equal(t, []string{"SELECT", "SELECT", "SELECT"}, log.take(), "PeriodicHistory: the definition, its jobs, their runs")
	_, err = ListPeriodics(at(0), db)
	require.NoError(t, err)
	assert.Equal(t, []string{"SELECT"}, log.take(), "ListPeriodics")
	require.NoError(t, DeletePeriodic(at(4*time.Minute), db, slug))
	assert.Equal(t, tx("SELECT", "DELETE", "INSERT"), log.take(), "DeletePeriodic")

	require.NoError(t, DeletePeriodic(at(4*time.Minute), db, "count.r"))
	skip := PeriodicSpec{Slug: "count.skip", Kind: "count.skip", Every: time.Minute, Active: true, Overlap: OverlapSkip}
	require.NoError(t, UpsertPeriodic(at(4*time.Minute), db, skip))
	_, err = s.Tick(at(5 * time.Minute))
	require.NoError(t, err)
	log.take()
	_, err = s.Tick(at(6 * time.Minute))
	require.NoError(t, err)
	assert.Equal(t, []string{"SELECT", "INSERT", "UPDATE"}, log.take(),
		"a tick whose bucket meets a live fire of an OverlapSkip schedule: the cursor alone, with no read of the fire")
	_, err = TriggerPeriodic(at(6*time.Minute), NewClient(db), skip.Slug)
	require.ErrorIs(t, err, ErrAlreadyEnqueued)
	assert.Equal(t, []string{"BEGIN", "SELECT", "INSERT", "SELECT", "ROLLBACK"}, log.take(),
		"TriggerPeriodic refused by a live fire: the lock, the refused job, and the holder's read")
	_, err = SkipMissedFires(at(9*time.Minute), db, skip.Slug)
	require.NoError(t, err)
	assert.Equal(t, tx("SELECT", "UPDATE", "INSERT"), log.take(), "SkipMissedFires: the lock, the cursor and the entry")
	_, err = SkipMissedFires(at(9*time.Minute), db, skip.Slug)
	require.NoError(t, err)
	assert.Equal(t, tx("SELECT"), log.take(), "SkipMissedFires with nothing to skip")

	require.NoError(t, PublishKinds(at(0), db, catalogRegistry()))
	assert.Equal(t, []string{"INSERT"}, log.take(), "PublishKinds: one statement for every kind")
	_, err = ListKinds(at(0), db)
	require.NoError(t, err)
	assert.Equal(t, []string{"SELECT"}, log.take(), "ListKinds")
}
