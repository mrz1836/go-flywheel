package core

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	_ "time/tzdata" // the zone database, so the tests run on a host without one

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// zoneFor loads a zone, failing the test without it.
func zoneFor(t testing.TB, name string) *time.Location {
	t.Helper()
	loc, err := time.LoadLocation(name)
	require.NoError(t, err)
	return loc
}

// storedText reads one value as SQLite holds it.
func storedText(t testing.TB, db Executor, query string, args ...any) string {
	t.Helper()
	var text string
	require.NoError(t, db.QueryRow(context.Background(), query, args...).Scan(&text))
	return text
}

// logStatements records the leading word of each statement sent through db.
func logStatements(t testing.TB, db Executor) *statementLog {
	t.Helper()
	log := &statementLog{}
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		log.mu.Lock()
		defer log.mu.Unlock()
		log.verbs = append(log.verbs, sqlVerb(query))
		return nil
	}})
	return log
}

// TestDueTimesCompareAsInstantsSQLite proves a job is claimed when it is due
// whatever zone its time was given in and whatever zone the process runs in: as
// text in their own zones, a UTC time looks hours late to a clock west of it
// and hours early to one east of it.
func TestDueTimesCompareAsInstantsSQLite(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 1, 15, 17, 0, 0, 0, time.UTC)
	for _, clockZone := range []string{"America/New_York", "Asia/Tokyo", "UTC"} {
		for _, jobZone := range []string{"America/New_York", "Asia/Tokyo", "UTC"} {
			t.Run(clockZone+" clock, "+jobZone+" job", func(t *testing.T) {
				t.Parallel()
				db := newDB(t)
				ctx := fixedClockCtx(now.In(zoneFor(t, clockZone)))
				enqueue := func(at time.Time) string {
					at = at.In(zoneFor(t, jobZone))
					id, err := Enqueue(ctx, NewClient(db), "k", []byte(`{}`), InsertOpts{Queue: "q", ScheduleAt: &at})
					require.NoError(t, err)
					return id
				}
				enqueue(now.Add(time.Minute))
				due := enqueue(now.Add(-time.Minute))

				claimed, err := driverForTest(t, db).Dequeue(ctx, []string{"q"}, "", true, 10, time.Minute)
				require.NoError(t, err)
				require.Len(t, claimed, 1)
				assert.Equal(t, due, claimed[0].ID)
			})
		}
	}
}

// TestALeaseAcrossTheAutumnClockChangeIsNotSweptSQLite proves a live lease
// survives the hour the clock goes back: taken at 01:59:50 EDT for thirty
// seconds, it ends at 01:00:20 EST, which as local text is before every sweep of
// that half-minute.
func TestALeaseAcrossTheAutumnClockChangeIsNotSweptSQLite(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	driver := driverForTest(t, db)
	taken := time.Date(2026, 11, 1, 5, 59, 50, 0, time.UTC).In(zoneFor(t, "America/New_York"))
	require.Equal(t, "01:59:50 EDT", taken.Format("15:04:05 MST"))
	require.Equal(t, "01:00:20 EST", taken.Add(30*time.Second).Format("15:04:05 MST"))

	id, err := Enqueue(fixedClockCtx(taken), NewClient(db), "k", []byte(`{}`), InsertOpts{Queue: "q"})
	require.NoError(t, err)
	claimed, err := driver.Dequeue(fixedClockCtx(taken), []string{"q"}, "", true, 1, 30*time.Second)
	require.NoError(t, err)
	require.Len(t, claimed, 1)

	n, err := newScheduler(t, db).Sweep(fixedClockCtx(taken.Add(5 * time.Second)))
	require.NoError(t, err)
	assert.Zero(t, n, "the lease has 25 seconds left")
	assert.Equal(t, string(StateRunning), storedText(t, db, `SELECT state FROM jobs WHERE id = $1`, id))

	n, err = newScheduler(t, db).Sweep(fixedClockCtx(taken.Add(time.Hour)))
	require.NoError(t, err)
	assert.Equal(t, 1, n, "and is reclaimed once it ends")
}

// TestCronKeepsTheClocksZoneSQLite proves a cron that names no zone keeps firing
// at its local hour, on every path that computes its next fire, though the
// next_run_at it starts from comes back from the database in UTC: across a
// clock change, through a backfill, and on a resume.
func TestCronKeepsTheClocksZoneSQLite(t *testing.T) {
	t.Parallel()
	ny := zoneFor(t, "America/New_York")
	day := func(d, hour int) time.Time { return time.Date(2026, 3, d, hour, 0, 0, 0, ny) }
	db := newDB(t)
	sched := newScheduler(t, db)
	next := func() time.Time { return mustPeriodic(t, db, "nine").NextRunAt }

	// The clock goes forward on 8 March.
	require.NoError(t, UpsertPeriodic(fixedClockCtx(day(6, 12)), db, PeriodicSpec{Slug: "nine", Kind: "k", Cron: "0 9 * * *", Active: true}))
	assert.Equal(t, "2026-03-07 14:00:00+00:00", storedText(t, db, `SELECT CAST(next_run_at AS TEXT) FROM job_periodics`))
	n, err := sched.Tick(fixedClockCtx(day(7, 9)))
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.True(t, next().Equal(day(8, 9)), "09:00 daylight time, not %s", next())

	n, err = sched.Tick(fixedClockCtx(day(11, 10)))
	require.NoError(t, err)
	assert.Equal(t, 4, n)
	for i, fire := range mustHistory(t, db, "nine")[:4] {
		assert.True(t, fire.FiredAt.Equal(day(11-i, 9)), "the backfill's fire %s", fire.FiredAt)
	}

	require.NoError(t, PausePeriodic(fixedClockCtx(day(11, 11)), db, "nine"))
	require.NoError(t, ResumePeriodic(fixedClockCtx(day(14, 11)), db, "nine"))
	assert.True(t, next().Equal(day(15, 9)), "the resume's next fire %s", next())
}

// mixedZoneTexts are the forms one instant is found in: the core's in two zones
// and in UTC, and what a host's SQL or another driver may have written.
func mixedZoneTexts() []string {
	return []string{
		"2026-03-08 09:30:00.5-05:00",
		"2026-03-08 23:30:00.5+09:00",
		"2026-03-08 14:30:00.5+00:00",
		"2026-03-08 14:30:00.500+00:00",
		"2026-03-08T14:30:00.5Z",
		"2026-03-08T09:30:00.5-05:00",
		"2026-03-08 14:30:00.500",
		"2026-03-08 09:30:00.5 -0500 EST m=+0.012345",
		"2026-03-08 20:00:00.5 +0530 +0530",
		"2026-03-08 09:30:00,5-05:00",
		"2026-03-08 14:30:00,5+00:00",
		"2026-03-08 14:30:00.500000000001+00:00",
	}
}

// canonicalMixedTime is the one text every mixedZoneTexts form becomes.
const canonicalMixedTime = "2026-03-08 14:30:00.5+00:00"

// seedMixedZones writes a row to every runtime table for each of
// mixedZoneTexts, with that text in every time column, and returns how many
// rows it wrote. The rows of a table differ in their key.
func seedMixedZones(t testing.TB, db Executor) int {
	t.Helper()
	want, err := latestExpectedSchema(DialectSQLite)
	require.NoError(t, err)
	total := 0
	for _, table := range want.Tables {
		for i, text := range mixedZoneTexts() {
			var (
				a       sqlArgs
				names   []string
				holders []string
			)
			for _, c := range table.Columns {
				var v any
				switch {
				case c.Type == "datetime":
					v = text
				case c.Type == "INTEGER":
					v = i
				case c.Type == "TEXT" && c.Name != "unique_key" && c.Name != "unique_active_key":
					v = table.Name + "-" + string(rune('a'+i))
				case c.NotNull && c.Default == "":
					v = "{}"
				default:
					continue
				}
				names, holders = append(names, c.Name), append(holders, a.bind(v))
			}
			mustExec(t, db, "INSERT INTO "+table.Name+" ("+strings.Join(names, ", ")+") VALUES ("+strings.Join(holders, ", ")+")", a.vals...)
			total++
		}
	}
	return total
}

// assertEveryTimeIsCanonical checks every time column of every row
// seedMixedZones wrote.
func assertEveryTimeIsCanonical(t testing.TB, db Executor) {
	t.Helper()
	want, err := latestExpectedSchema(DialectSQLite)
	require.NoError(t, err)
	checked := 0
	for _, table := range want.Tables {
		for _, c := range table.Columns {
			if c.Type != "datetime" {
				continue
			}
			checked++
			texts, err := queryStrings(context.Background(), db, "SELECT CAST("+c.Name+" AS TEXT) FROM "+table.Name)
			require.NoError(t, err)
			require.Len(t, texts, len(mixedZoneTexts()), "%s keeps every row", table.Name)
			for _, text := range texts {
				assert.Equal(t, canonicalMixedTime, text, "%s.%s", table.Name, c.Name)
			}
		}
	}
	assert.Equal(t, 36, checked, "the runtime's sixteen tables carry 36 time columns")
}

// TestMigrateRewritesAMixedZoneDatabaseSQLite proves Migrate converts every time
// column of every table, whatever wrote it, and that the next one only reads.
func TestMigrateRewritesAMixedZoneDatabaseSQLite(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	seedMixedZones(t, db)
	require.NoError(t, Migrate(db))
	assertEveryTimeIsCanonical(t, db)

	log := logStatements(t, db)
	require.NoError(t, Migrate(db))
	for _, verb := range log.take() {
		assert.NotContains(t, []string{"BEGIN", "UPDATE", "INSERT", "DELETE"}, verb, "a second Migrate only reads")
	}
	n, err := NormalizeRunTimestamps(context.Background(), db)
	require.NoError(t, err)
	assert.Zero(t, n)
	assert.Equal(t, []string{"SELECT", "SELECT"}, log.take(), "the tables' columns, then one probe of them all")
}

// TestSchedulerRunRewritesTimesBeforeItsFirstPassSQLite proves a host that
// never calls Migrate is converted at its Scheduler's start, before any pass
// compares a time; and that a start that could not convert retries until it can,
// then stops trying.
func TestSchedulerRunRewritesTimesBeforeItsFirstPassSQLite(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	mustExec(t, db, `INSERT INTO job_queues (queue, updated_at) VALUES ('q', '2026-03-08 09:30:00.5-05:00')`)
	stored := func() string { return storedText(t, db, `SELECT CAST(updated_at AS TEXT) FROM job_queues`) }
	var down atomic.Bool
	down.Store(true)
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if down.Load() && strings.Contains(query, "NOT GLOB") {
			return errors.New("unreachable")
		}
		return nil
	}})
	h := &captureHandler{}
	sched := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), Driver: driverForTest(t, db), Logger: slog.New(h), Election: ElectionOff,
	})
	names := func() []string {
		var out []string
		for _, a := range sched.activities() {
			out = append(out, a.name)
		}
		return out
	}
	stopped, cancel := context.WithCancel(context.Background())
	cancel()

	sched.normalizeTimesOnce(context.Background())
	assert.True(t, h.has("jobs: rewriting stored times in UTC failed"))
	assert.Contains(t, names(), "timestamps", "a start that failed retries")
	assert.Contains(t, stored(), "-05:00")

	down.Store(false)
	sched.normalizeTimesOnce(context.Background())
	assert.Equal(t, canonicalMixedTime, stored())
	assert.NotContains(t, names(), "timestamps", "and once it has, the retry is over")

	mustExec(t, db, `UPDATE job_queues SET updated_at = '2026-03-08 09:30:00.5-05:00'`)
	fresh := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Driver: driverForTest(t, db), Election: ElectionOff})
	require.ErrorIs(t, fresh.Run(stopped), context.Canceled)
	assert.Contains(t, stored(), "-05:00", "a Run already cancelled converts nothing")
	ctx, cancelRun := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- fresh.Run(ctx) }()
	require.Eventually(t, func() bool { return stored() == canonicalMixedTime }, 30*time.Second, 5*time.Millisecond)
	cancelRun()
	require.ErrorIs(t, <-done, context.Canceled)
}

// TestNormalizeRewritesInBatchesSQLite proves a large table is rewritten in
// transactions of at most normalizeBatchSize rows, that a value which is no
// time is passed over rather than read for ever, and that the count is of the
// rows changed.
func TestNormalizeRewritesInBatchesSQLite(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	const rows = 2*normalizeBatchSize + 1
	mustExec(t, db, `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < $1)
		INSERT INTO job_queue_samples (queue, sampled_at, ready, scheduled_ahead, running, paused, oldest_ready_ms)
		SELECT printf('q%05d', i), '2026-03-08 09:30:00.5-05:00', 0, 0, 0, 0, 0 FROM n`, rows)
	mustExec(t, db, `UPDATE job_queue_samples SET sampled_at = 'soon' WHERE queue = 'q00001'`)

	log := logStatements(t, db)
	n, err := NormalizeRunTimestamps(context.Background(), db)
	require.NoError(t, err)
	assert.EqualValues(t, rows-1, n)
	updates, begins := 0, 0
	for _, verb := range log.take() {
		switch verb {
		case "BEGIN":
			begins++
			updates = 0
		case "UPDATE":
			updates++
			assert.LessOrEqual(t, updates, normalizeBatchSize)
		}
	}
	assert.Equal(t, 3, begins)
	assert.Equal(t, "soon", storedText(t, db, `SELECT CAST(sampled_at AS TEXT) FROM job_queue_samples WHERE queue = 'q00001'`))
	n, err = NormalizeRunTimestamps(context.Background(), db)
	require.NoError(t, err)
	assert.Zero(t, n)
}

// TestParseSQLiteTimeReadsEveryForm covers the forms without seconds, which no
// fraction of a second can be written in, and what is no time.
func TestParseSQLiteTimeReadsEveryForm(t *testing.T) {
	t.Parallel()
	for text, want := range map[string]string{
		"2026-03-08T09:30Z":              "2026-03-08 09:30:00+00:00",
		"2026-03-08 09:30-05:00":         "2026-03-08 14:30:00+00:00",
		"2026-03-08T09:30":               "2026-03-08 09:30:00+00:00",
		"2026-03-08":                     "2026-03-08 00:00:00+00:00",
		"2026-03-08 09:30:00.1234567899": "2026-03-08 09:30:00.123456789+00:00",
		"soon":                           "",
		"1767225600":                     "",
		"":                               "",
	} {
		at, ok := parseSQLiteTime(text)
		if want == "" {
			assert.False(t, ok, "%q is no time", text)
			continue
		}
		require.True(t, ok, text)
		assert.Equal(t, want, sqliteTimeText(at), text)
	}
}

// TestNormalizeMergesOneInstantInTwoZonesSQLite proves two entries that are the
// same once in UTC, in a table whose key holds the time, become one.
func TestNormalizeMergesOneInstantInTwoZonesSQLite(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	mustExec(t, db, `INSERT INTO job_run_finishes (finished_at, run_id) VALUES
		('2026-03-08 09:30:00.5-05:00', 'r'), ('2026-03-08 14:30:00.5+00:00', 'r'), ('2026-03-08 23:30:00.5+09:00', 'r')`)
	_, err := NormalizeRunTimestamps(context.Background(), db)
	require.NoError(t, err)
	texts, err := queryStrings(context.Background(), db, `SELECT CAST(finished_at AS TEXT) FROM job_run_finishes`)
	require.NoError(t, err)
	assert.Equal(t, []string{canonicalMixedTime}, texts)
}
