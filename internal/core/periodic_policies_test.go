package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// skippedMessage is the line the Scheduler logs, at debug, for each bucket a
// policy skips.
const skippedMessage = "jobs: periodic fire skipped"

// setJobState moves job id to state directly, as a runner claiming or
// finishing it would leave it.
func setJobState(t testing.TB, db Executor, id string, state JobState) {
	t.Helper()
	mustExec(t, db, `UPDATE jobs SET state = $1 WHERE id = $2`, string(state), id)
}

// liveJobCount counts kind's live jobs: those a unique active key still holds.
func liveJobCount(t testing.TB, db Executor, kind string) int64 {
	t.Helper()
	return countRows(t, db, "jobs WHERE kind = $1 AND deleted_at IS NULL AND state IN "+liveStatesSQL(), kind)
}

// loggingScheduler builds a Scheduler over db that logs to h, with the Driver
// db's dialect selects, for a test that drives Tick directly.
func loggingScheduler(t *testing.T, db Executor, h *captureHandler) *Scheduler {
	t.Helper()
	return newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), Driver: driverForTest(t, db), Logger: slog.New(h),
	})
}

// periodicView reads slug's definition through ListPeriodics.
func periodicView(t *testing.T, db Executor, slug string) PeriodicView {
	t.Helper()
	views, err := ListPeriodics(context.Background(), db)
	require.NoError(t, err)
	for _, v := range views {
		if v.Slug == slug {
			return v
		}
	}
	require.Failf(t, "no definition", "%s is not listed", slug)
	return PeriodicView{}
}

// assertSkipped requires h to hold one skipped-fire line per bucket, in order,
// each naming slug and reason.
func assertSkipped(t *testing.T, h *captureHandler, slug, reason string, buckets ...time.Time) {
	t.Helper()
	lines := h.recordsFor(skippedMessage)
	require.Len(t, lines, len(buckets), "one line per skipped bucket")
	for i, line := range lines {
		assert.Equal(t, slug, line.attrs["slug"].String())
		assert.Equal(t, reason, line.attrs["reason"].String())
		assertSameInstant(t, buckets[i], line.attrs["bucket"].Time(), "the skipped bucket")
	}
}

// overlapSkipSuite proves OverlapSkip holds a schedule's buckets while its fire
// runs: the fire carries the schedule's active key beside its bucket key; the
// buckets that come due while it runs enqueue nothing, are not remembered, are
// logged, and move the cursor past now; and once the fire ends the next bucket
// fires.
func overlapSkipSuite(t *testing.T, db Executor) {
	t.Helper()
	t0 := periodicClock()
	at := pauseClock(t0)
	h := &captureHandler{}
	s := loggingScheduler(t, db, h)
	require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{
		Slug: "sweep", Kind: "test.sweep", Every: time.Minute, Active: true, Overlap: OverlapSkip,
	}))

	n, err := s.Tick(at(time.Minute))
	require.NoError(t, err)
	require.Equal(t, 1, n, "the first bucket fires")
	first := firedJobID(t, db, "sweep", t0.Add(time.Minute))
	job := jobRowByID(t, db, first)
	require.NotNil(t, job.UniqueActiveKey, "the fire carries the schedule's active key")
	assert.Equal(t, "flywheel:periodic:sweep", *job.UniqueActiveKey)
	require.NotNil(t, job.UniqueKey, "beside its bucket key")
	assert.Equal(t, fmt.Sprintf("sweep@%d", t0.Add(time.Minute).Unix()), *job.UniqueKey)
	setJobState(t, db, first, StateRunning)

	n, err = s.Tick(at(4 * time.Minute))
	require.NoError(t, err)
	assert.Zero(t, n, "no bucket fires while the first fire runs")
	assert.EqualValues(t, 1, jobCount(t, db, "test.sweep"))
	row := mustPeriodic(t, db, "sweep")
	assertSameInstant(t, t0.Add(5*time.Minute), row.NextRunAt, "the cursor moves past now")
	assert.Len(t, decodeFires(row.RecentJobs), 1, "a skipped bucket is not remembered")
	assertSkipped(t, h, "sweep", "overlap", t0.Add(2*time.Minute), t0.Add(3*time.Minute), t0.Add(4*time.Minute))

	setJobState(t, db, first, StateSucceeded)
	n, err = s.Tick(at(5 * time.Minute))
	require.NoError(t, err)
	assert.Equal(t, 1, n, "once the fire ends, the next bucket fires")
	assert.EqualValues(t, 2, jobCount(t, db, "test.sweep"))
	assert.Len(t, decodeFires(mustPeriodic(t, db, "sweep").RecentJobs), 2)
}

// overlapSkipCatchUpSuite proves one pass makes one fire of an OverlapSkip schedule,
// though it finds several buckets due and the first one's job has finished before the
// pass comes to the second: the buckets are skipped and logged, and the cursor moves past
// now. The hook finishes that job before the pass sends another job's insert.
func overlapSkipCatchUpSuite(t *testing.T, db Executor) {
	t.Helper()
	t0 := periodicClock()
	at := pauseClock(t0)
	h := &captureHandler{}
	s := loggingScheduler(t, db, h)
	require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{
		Slug: "sweep", Kind: "test.sweep", Every: time.Minute, Active: true, Overlap: OverlapSkip,
	}))
	hookStatements(t, db, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
		if !strings.HasPrefix(normalizeSQL(query), "INSERT INTO jobs ") {
			return nil
		}
		_, err := stmtConn(ctx).Exec(ctx, `UPDATE jobs SET state = $1`, string(StateSucceeded))
		return err
	}})

	n, err := s.Tick(at(4 * time.Minute))
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.EqualValues(t, 1, jobCount(t, db, "test.sweep"))
	row := mustPeriodic(t, db, "sweep")
	fires := decodeFires(row.RecentJobs)
	require.Len(t, fires, 1)
	assertSameInstant(t, t0.Add(time.Minute), fires[0].FiredAt, "the oldest bucket fires")
	assertSameInstant(t, t0.Add(5*time.Minute), row.NextRunAt, "the cursor moves past now")
	assertSkipped(t, h, "sweep", "overlap", t0.Add(2*time.Minute), t0.Add(3*time.Minute), t0.Add(4*time.Minute))
}

// TestPeriodicOverlapSkipCatchesUpOnce runs the catch-up on SQLite.
func TestPeriodicOverlapSkipCatchesUpOnce(t *testing.T) {
	t.Parallel()
	overlapSkipCatchUpSuite(t, newDB(t))
}

// TestPeriodicOverlapSkip runs OverlapSkip on SQLite.
func TestPeriodicOverlapSkip(t *testing.T) {
	t.Parallel()
	overlapSkipSuite(t, newDB(t))
}

// overlapAllowSuite is overlapSkipSuite with no policy: every bucket fires
// while the first fire runs, each with no active key, and nothing is logged as
// skipped. It guards the default, which is the behavior before the policies.
func overlapAllowSuite(t *testing.T, db Executor) {
	t.Helper()
	t0 := periodicClock()
	at := pauseClock(t0)
	h := &captureHandler{}
	s := loggingScheduler(t, db, h)
	require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{
		Slug: "sweep", Kind: "test.sweep", Every: time.Minute, Active: true,
	}))

	n, err := s.Tick(at(time.Minute))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	first := firedJobID(t, db, "sweep", t0.Add(time.Minute))
	setJobState(t, db, first, StateRunning)

	n, err = s.Tick(at(4 * time.Minute))
	require.NoError(t, err)
	assert.Equal(t, 3, n, "every bucket fires while the first fire runs")
	ids, err := queryStrings(context.Background(), db, `SELECT id FROM jobs WHERE kind = $1 AND deleted_at IS NULL`,
		"test.sweep")
	require.NoError(t, err)
	require.Len(t, ids, 4)
	for _, id := range ids {
		assert.Nil(t, jobRowByID(t, db, id).UniqueActiveKey, "a fire of an allowing schedule carries no active key")
	}

	setJobState(t, db, first, StateSucceeded)
	n, err = s.Tick(at(5 * time.Minute))
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.EqualValues(t, 5, jobCount(t, db, "test.sweep"))
	assert.Empty(t, h.recordsFor(skippedMessage), "nothing is skipped")
}

// TestPeriodicOverlapAllowIsTodaysBehavior runs the default on SQLite.
func TestPeriodicOverlapAllowIsTodaysBehavior(t *testing.T) {
	t.Parallel()
	overlapAllowSuite(t, newDB(t))
}

// overlapSkipTwoSchedulersSuite proves the guard holds across Schedulers: two
// tick one OverlapSkip schedule at once, a minute apart, so each races a
// bucket of its own, and in every round exactly one fire is live afterwards.
func overlapSkipTwoSchedulersSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	t0 := periodicClock()
	at := pauseClock(t0)
	require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{
		Slug: "race", Kind: "test.race", Every: time.Minute, Active: true, Overlap: OverlapSkip,
	}))
	schedulers := []*Scheduler{tickingScheduler(t, db), tickingScheduler(t, db)}

	for round := range 5 {
		var (
			wg    sync.WaitGroup
			start = make(chan struct{})
			errs  = make([]error, len(schedulers))
		)
		for i, s := range schedulers {
			wg.Go(func() {
				<-start
				_, errs[i] = s.Tick(at(time.Duration(2*round+1+i) * time.Minute))
			})
		}
		close(start)
		wg.Wait()
		require.NoError(t, errors.Join(errs...), "round %d", round)
		assert.EqualValues(t, 1, liveJobCount(t, db, "test.race"), "round %d: one live fire", round)
		mustExec(t, db, `UPDATE jobs SET state = $1 WHERE kind = $2`, string(StateSucceeded), "test.race")
	}
}

// TestPeriodicOverlapSkipTwoSchedulers runs the race on a SQLite WAL file,
// whose writers wait for each other.
func TestPeriodicOverlapSkipTwoSchedulers(t *testing.T) {
	t.Parallel()
	overlapSkipTwoSchedulersSuite(t, sqliteOpener)
}

// catchUpCase is one row of catchUpPoliciesSuite: a schedule five hourly
// buckets behind, ticked late after its newest, and the buckets it fires, as
// offsets from the suite's start.
type catchUpCase struct {
	name  string
	spec  PeriodicSpec
	late  time.Duration
	fired []time.Duration
}

// catchUpCases are the policies over an interval and a cron with the same
// hourly grid: five buckets overdue, at one to five hours, the newest ten
// minutes or thirty seconds late. The interval is longer than the grace (one
// minute), or CatchUpNone would be CatchUpLatest.
//
//nolint:gochecknoglobals // shared table
var catchUpCases = []catchUpCase{
	{
		name: "missed replays every bucket up to BackfillCap", spec: PeriodicSpec{Every: time.Hour},
		late: 10 * time.Minute, fired: []time.Duration{time.Hour, 2 * time.Hour, 3 * time.Hour, 4 * time.Hour, 5 * time.Hour},
	},
	{
		name: "missed with MaxCatchUp 3 replays the newest three", spec: PeriodicSpec{Every: time.Hour, MaxCatchUp: 3},
		late: 10 * time.Minute, fired: []time.Duration{3 * time.Hour, 4 * time.Hour, 5 * time.Hour},
	},
	{
		name: "latest fires the newest bucket", spec: PeriodicSpec{Every: time.Hour, CatchUp: CatchUpLatest},
		late: 10 * time.Minute, fired: []time.Duration{5 * time.Hour},
	},
	{
		name: "none skips a bucket ten minutes late", spec: PeriodicSpec{Every: time.Hour, CatchUp: CatchUpNone},
		late: 10 * time.Minute,
	},
	{
		name: "none fires a bucket thirty seconds late", spec: PeriodicSpec{Every: time.Hour, CatchUp: CatchUpNone},
		late: 30 * time.Second, fired: []time.Duration{5 * time.Hour},
	},
	{
		name: "a cron with MaxCatchUp 3", spec: PeriodicSpec{Cron: "0 * * * *", MaxCatchUp: 3},
		late: 10 * time.Minute, fired: []time.Duration{3 * time.Hour, 4 * time.Hour, 5 * time.Hour},
	},
	{
		name: "a cron, latest", spec: PeriodicSpec{Cron: "0 * * * *", CatchUp: CatchUpLatest},
		late: 10 * time.Minute, fired: []time.Duration{5 * time.Hour},
	},
	{
		name: "a cron, none, ten minutes late", spec: PeriodicSpec{Cron: "0 * * * *", CatchUp: CatchUpNone},
		late: 10 * time.Minute,
	},
	{
		name: "a cron, none, thirty seconds late", spec: PeriodicSpec{Cron: "0 * * * *", CatchUp: CatchUpNone},
		late: 30 * time.Second, fired: []time.Duration{5 * time.Hour},
	},
}

// catchUpPoliciesSuite runs each catch-up case on a database of its own: the
// fires are the case's buckets, each due at its own time; the cursor lands on
// the first fire after now whatever fired; and a bucket CatchUpNone skips is
// logged.
func catchUpPoliciesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	t0 := time.Date(2026, 4, 6, 0, 0, 0, 0, time.FixedZone("UTC+9", 9*3600))
	at := pauseClock(t0)
	for _, tc := range catchUpCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			h := &captureHandler{}
			spec := tc.spec
			spec.Slug, spec.Kind, spec.Active = "report", "test.report", true
			require.NoError(t, UpsertPeriodic(at(0), db, spec))
			assertSameInstant(t, t0.Add(time.Hour), mustPeriodic(t, db, "report").NextRunAt, "the first fire")

			n, err := loggingScheduler(t, db, h).Tick(at(5*time.Hour + tc.late))
			require.NoError(t, err)
			assert.Equal(t, len(tc.fired), n)
			assert.EqualValues(t, len(tc.fired), jobCount(t, db, "test.report"))
			for _, offset := range tc.fired {
				job := jobRowByID(t, db, firedJobID(t, db, "report", t0.Add(offset)))
				assertSameInstant(t, t0.Add(offset), job.ScheduledAt, "a fire is due at its bucket")
			}
			assertSameInstant(t, t0.Add(6*time.Hour), mustPeriodic(t, db, "report").NextRunAt,
				"the cursor is the first fire after now")
			if len(tc.fired) == 0 {
				assertSkipped(t, h, "report", "catch-up", t0.Add(5*time.Hour))
			} else {
				assert.Empty(t, h.recordsFor(skippedMessage), "a bucket beyond the cap drops silently")
			}
		})
	}
}

// TestPeriodicCatchUpPolicies runs the catch-up policies on SQLite.
func TestPeriodicCatchUpPolicies(t *testing.T) {
	t.Parallel()
	catchUpPoliciesSuite(t, sqliteOpener)
}

// TestCatchUpGraceIsTheLongestOfItsParts proves the grace a CatchUpNone bucket
// fires within: one minute at the defaults, twice a long tick interval, the
// lease plus the poll interval of a long election, and the election's parts
// only while it is on.
func TestCatchUpGraceIsTheLongestOfItsParts(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	for _, tc := range []struct {
		name string
		cfg  SchedulerConfig
		want time.Duration
	}{
		{name: "the defaults", want: time.Minute},
		{name: "a long tick interval", cfg: SchedulerConfig{TickInterval: 45 * time.Second}, want: 90 * time.Second},
		{
			name: "a long election", cfg: SchedulerConfig{LeaderLease: time.Minute, LeaderPollInterval: 10 * time.Second},
			want: 70 * time.Second,
		},
		{name: "a long lease with the election off", cfg: SchedulerConfig{
			Election: ElectionOff, LeaderLease: time.Minute, LeaderPollInterval: 10 * time.Second,
		}, want: time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := tc.cfg
			cfg.DB, cfg.Client = db, NewClient(db)
			assert.Equal(t, tc.want, newSchedulerCfg(t, cfg).catchUpGrace)
		})
	}
}

// declaredPoliciesSuite proves a declaration's policies are applied like the
// rest of it: on start, over whatever an upsert set since, and on the
// reconcile's re-creation, each reported by PeriodicView; and a policy change
// keeps the cursor.
func declaredPoliciesSuite(t *testing.T, db Executor) {
	t.Helper()
	t0 := periodicClock()
	at := pauseClock(t0)
	spec := PeriodicSpec{
		Slug: "nightly-report", Kind: "test.report", Every: time.Hour, Active: true,
		Overlap: OverlapSkip, CatchUp: CatchUpNone,
	}
	declaringScheduler(t, db, &captureHandler{}, 0, spec).applyDeclaredPeriodics(at(0))
	v := periodicView(t, db, spec.Slug)
	assert.Equal(t, OverlapSkip, v.Overlap, "applied on start")
	assert.Equal(t, CatchUpNone, v.CatchUp)
	assert.Zero(t, v.MaxCatchUp)
	cursor := v.NextRunAt

	require.NoError(t, UpsertPeriodic(at(10*time.Minute), db, PeriodicSpec{
		Slug: spec.Slug, Kind: spec.Kind, Every: time.Hour, Active: true, MaxCatchUp: 4,
	}))
	v = periodicView(t, db, spec.Slug)
	assert.Equal(t, OverlapAllow, v.Overlap, "an upsert writes its policies, the empty ones as their defaults")
	assert.Equal(t, CatchUpMissed, v.CatchUp)
	assert.Equal(t, 4, v.MaxCatchUp)
	assertSameInstant(t, cursor, v.NextRunAt, "a policy change keeps the cursor")

	declaringScheduler(t, db, &captureHandler{}, 0, spec).applyDeclaredPeriodics(at(20 * time.Minute))
	v = periodicView(t, db, spec.Slug)
	assert.Equal(t, OverlapSkip, v.Overlap, "the declaration wins on the next start")
	assert.Equal(t, CatchUpNone, v.CatchUp)
	assert.Zero(t, v.MaxCatchUp)
	assertSameInstant(t, cursor, v.NextRunAt, "and keeps the cursor")

	require.NoError(t, DeletePeriodic(at(30*time.Minute), db, spec.Slug))
	n, err := declaringScheduler(t, db, &captureHandler{}, 0, spec).ReconcilePeriodics(at(31 * time.Minute))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	v = periodicView(t, db, spec.Slug)
	assert.Equal(t, OverlapSkip, v.Overlap, "the reconcile re-creates the declared policies")
	assert.Equal(t, CatchUpNone, v.CatchUp)
}

// TestDeclaredPeriodicAppliesPolicies runs the declared policies on SQLite.
func TestDeclaredPeriodicAppliesPolicies(t *testing.T) {
	t.Parallel()
	declaredPoliciesSuite(t, newDB(t))
}

// triggerOverlapSkipSuite proves TriggerPeriodic respects OverlapSkip: while a
// fire is live, a manual run is refused with an *AlreadyEnqueuedError naming
// it, and writes nothing; once the fire ends, the run lands with the
// schedule's active key, and holds the schedule's next bucket in turn.
func triggerOverlapSkipSuite(t *testing.T, db Executor) {
	t.Helper()
	t0 := periodicClock()
	at := pauseClock(t0)
	client := NewClient(db)
	s := tickingScheduler(t, db)
	require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{
		Slug: "sync", Kind: "test.sync", Every: time.Hour, Active: true, Overlap: OverlapSkip,
	}))
	n, err := s.Tick(at(time.Hour))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	fired := firedJobID(t, db, "sync", t0.Add(time.Hour))
	before := mustPeriodic(t, db, "sync")

	_, err = TriggerPeriodic(WithActor(at(time.Hour+time.Minute), scheduleOperator), client, "sync")
	require.ErrorIs(t, err, ErrAlreadyEnqueued)
	var held *AlreadyEnqueuedError
	require.ErrorAs(t, err, &held)
	assert.Equal(t, fired, held.ExistingID, "the error names the live fire")
	assert.Equal(t, "flywheel:periodic:sync", held.Key)
	assert.Contains(t, err.Error(), `flywheel: trigger periodic "sync"`)
	assert.EqualValues(t, 1, jobCount(t, db, "test.sync"), "nothing is enqueued")
	after := mustPeriodic(t, db, "sync")
	assert.JSONEq(t, string(before.RecentJobs), string(after.RecentJobs), "nor remembered")
	assert.Empty(t, auditRows(t, db, "sync"), "nor recorded")

	setJobState(t, db, fired, StateSucceeded)
	id, err := TriggerPeriodic(at(time.Hour+2*time.Minute), client, "sync")
	require.NoError(t, err, "once the fire ends, the manual run lands")
	job := jobRowByID(t, db, id)
	require.NotNil(t, job.UniqueActiveKey)
	assert.Equal(t, "flywheel:periodic:sync", *job.UniqueActiveKey, "with the schedule's active key")
	assert.Nil(t, job.UniqueKey, "and no bucket key")
	n, err = s.Tick(at(2 * time.Hour))
	require.NoError(t, err)
	assert.Zero(t, n, "the next bucket meets the manual run")
}

// TestTriggerPeriodicRespectsOverlapSkip runs the refused trigger on SQLite.
func TestTriggerPeriodicRespectsOverlapSkip(t *testing.T) {
	t.Parallel()
	triggerOverlapSkipSuite(t, newDB(t))
}

// policyValidationSuite proves the policies are checked before anything is
// written: an unknown value, a MaxCatchUp out of range, and a MaxCatchUp with a
// policy that fires one bucket at most are each a *ValidationError naming the
// field, from UpsertPeriodic and from a declaration alike; and the accepted
// forms are stored with an empty policy as its default.
func policyValidationSuite(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	base := PeriodicSpec{Slug: "checked", Kind: "test.checked", Every: time.Hour, Active: true}
	for _, tc := range []struct {
		name, field string
		edit        func(*PeriodicSpec)
	}{
		{"an unknown overlap policy", "overlap", func(s *PeriodicSpec) { s.Overlap = "queue" }},
		{"an unknown catch-up policy", "catch_up", func(s *PeriodicSpec) { s.CatchUp = "sometimes" }},
		{"a negative MaxCatchUp", "max_catch_up", func(s *PeriodicSpec) { s.MaxCatchUp = -1 }},
		{"a MaxCatchUp over 1,000", "max_catch_up", func(s *PeriodicSpec) { s.MaxCatchUp = 1001 }},
		{"a MaxCatchUp with CatchUpLatest", "max_catch_up", func(s *PeriodicSpec) {
			s.CatchUp, s.MaxCatchUp = CatchUpLatest, 3
		}},
		{"a MaxCatchUp with CatchUpNone", "max_catch_up", func(s *PeriodicSpec) {
			s.CatchUp, s.MaxCatchUp = CatchUpNone, 3
		}},
	} {
		spec := base
		tc.edit(&spec)
		err := UpsertPeriodic(ctx, db, spec)
		var verr *ValidationError
		require.ErrorAs(t, err, &verr, tc.name)
		require.ErrorIs(t, err, ErrValidation, tc.name)
		assert.Equal(t, tc.field, verr.Field, tc.name)
		assert.Zero(t, periodicRowCount(t, db, spec.Slug), "%s: nothing is written", tc.name)

		_, err = NewScheduler(SchedulerConfig{
			DB: db, Client: NewClient(db), Driver: driverForTest(t, db), Periodics: []PeriodicSpec{spec},
		})
		require.ErrorAs(t, err, &verr, "%s: a declaration is refused too", tc.name)
		assert.Equal(t, tc.field, verr.Field, tc.name)
	}

	for i, tc := range []struct {
		spec    PeriodicSpec
		overlap OverlapPolicy
		catchUp CatchUpPolicy
	}{
		{overlap: OverlapAllow, catchUp: CatchUpMissed},
		{spec: PeriodicSpec{Overlap: OverlapAllow, CatchUp: CatchUpMissed}, overlap: OverlapAllow, catchUp: CatchUpMissed},
		{spec: PeriodicSpec{Overlap: OverlapSkip, CatchUp: CatchUpLatest}, overlap: OverlapSkip, catchUp: CatchUpLatest},
		{spec: PeriodicSpec{CatchUp: CatchUpNone}, overlap: OverlapAllow, catchUp: CatchUpNone},
		{spec: PeriodicSpec{MaxCatchUp: 1}, overlap: OverlapAllow, catchUp: CatchUpMissed},
		{spec: PeriodicSpec{CatchUp: CatchUpMissed, MaxCatchUp: 1000}, overlap: OverlapAllow, catchUp: CatchUpMissed},
	} {
		spec := tc.spec
		spec.Slug, spec.Kind, spec.Every, spec.Active = fmt.Sprintf("accepted-%d", i), "test.accepted", time.Hour, true
		require.NoError(t, UpsertPeriodic(ctx, db, spec), spec.Slug)
		v := periodicView(t, db, spec.Slug)
		assert.Equal(t, tc.overlap, v.Overlap, spec.Slug)
		assert.Equal(t, tc.catchUp, v.CatchUp, spec.Slug)
		assert.Equal(t, spec.MaxCatchUp, v.MaxCatchUp, spec.Slug)
	}
}

// TestPeriodicSpecValidatesPolicies runs the policy checks on SQLite.
func TestPeriodicSpecValidatesPolicies(t *testing.T) {
	t.Parallel()
	policyValidationSuite(t, newDB(t))
}

// TestAHandEditedPolicyFailsOnlyItsDefinition proves a row naming a policy this
// release does not know fails its own fire, keeping its cursor, while the
// tick fires every other due definition; and that a manual run of it fails
// too, with nothing enqueued.
func TestAHandEditedPolicyFailsOnlyItsDefinition(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	t0 := periodicClock()
	at := pauseClock(t0)
	for _, slug := range []string{"edited-overlap", "edited-catch-up", "healthy"} {
		require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{Slug: slug, Kind: "test." + slug, Every: time.Minute, Active: true}))
	}
	mustExec(t, db, `UPDATE job_periodics SET overlap_policy = 'queue' WHERE slug = $1`, "edited-overlap")
	mustExec(t, db, `UPDATE job_periodics SET catch_up_policy = 'sometimes' WHERE slug = $1`, "edited-catch-up")

	n, err := tickingScheduler(t, db).Tick(at(time.Minute))
	require.ErrorIs(t, err, errPeriodicUnknownPolicy)
	assert.Contains(t, err.Error(), `"edited-overlap": overlap_policy "queue"`)
	assert.Contains(t, err.Error(), `"edited-catch-up": catch_up_policy "sometimes"`)
	assert.Equal(t, 1, n, "the healthy definition fires")
	assert.EqualValues(t, 1, jobCount(t, db, "test.healthy"))
	for _, slug := range []string{"edited-overlap", "edited-catch-up"} {
		assert.Zero(t, jobCount(t, db, "test."+slug), slug)
		assertSameInstant(t, t0.Add(time.Minute), mustPeriodic(t, db, slug).NextRunAt, slug+" keeps its cursor")
	}

	_, err = TriggerPeriodic(at(time.Minute), NewClient(db), "edited-overlap")
	require.ErrorIs(t, err, errPeriodicUnknownPolicy)
	assert.Zero(t, jobCount(t, db, "test.edited-overlap"), "a manual run enqueues nothing")
}

// TestCatchUpLimit proves the most buckets one fire enqueues for each policy:
// one for CatchUpLatest and CatchUpNone, whatever MaxCatchUp says; MaxCatchUp
// for CatchUpMissed, held to 1,000 for a row edited past it; and BackfillCap
// when MaxCatchUp is not positive.
func TestCatchUpLimit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		policy periodicPolicy
		want   int
	}{
		{name: "missed takes BackfillCap", policy: periodicPolicy{catchUp: CatchUpMissed}, want: 10},
		{name: "a negative MaxCatchUp takes BackfillCap", policy: periodicPolicy{catchUp: CatchUpMissed, maxCatchUp: -5}, want: 10},
		{name: "missed takes MaxCatchUp", policy: periodicPolicy{catchUp: CatchUpMissed, maxCatchUp: 3}, want: 3},
		{name: "a MaxCatchUp past 1,000 is held to it", policy: periodicPolicy{catchUp: CatchUpMissed, maxCatchUp: 1 << 30}, want: 1000},
		{name: "latest fires one", policy: periodicPolicy{catchUp: CatchUpLatest, maxCatchUp: 7}, want: 1},
		{name: "none fires one at most", policy: periodicPolicy{catchUp: CatchUpNone}, want: 1},
	} {
		assert.Equal(t, tc.want, tc.policy.limit(10), tc.name)
	}
}

// skipMissedFiresSuite proves SkipMissedFires moves an overdue schedule's
// cursor to its first fire after now, on its own grid, enqueues nothing, and
// records one entry under the actor with the cursor before and after; returns
// a cursor already ahead and writes nothing; moves a paused cron and keeps its
// pause; refuses an unknown slug and an actor the history can't record; and
// writes nothing when the audit hook fails.
func skipMissedFiresSuite(t *testing.T, db Executor) {
	t.Helper()
	t0 := periodicClock()
	at := pauseClock(t0)
	s := tickingScheduler(t, db)
	require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{
		Slug: "digest", Kind: "test.digest", Every: time.Minute, Active: true,
	}))

	operator := Actor{Type: ActorUser, ID: "ops-3", Reason: "the outage backlog is stale", Source: "cli"}
	next, err := SkipMissedFires(WithActor(at(5*time.Minute+30*time.Second), operator), db, "digest")
	require.NoError(t, err)
	assertSameInstant(t, t0.Add(6*time.Minute), next, "the first fire after now, on the schedule's grid")
	row := mustPeriodic(t, db, "digest")
	assertSameInstant(t, next, row.NextRunAt, "is the cursor")
	assertSameInstant(t, t0.Add(5*time.Minute+30*time.Second), row.UpdatedAt, "updated_at is now")
	assert.Zero(t, jobCount(t, db, "test.digest"), "nothing is enqueued")
	entries := auditRows(t, db, "digest")
	require.Len(t, entries, 1)
	assert.Equal(t, string(AuditTargetPeriodic), entries[0].TargetType)
	assert.Equal(t, string(AuditFiresSkipped), entries[0].Action)
	assert.Equal(t, "ops-3", entries[0].ActorID)
	assert.Equal(t, "the outage backlog is stale", entries[0].Reason)
	assert.Equal(t, map[string]any{
		"from": t0.Add(time.Minute).UTC().Format(time.RFC3339Nano),
		"to":   t0.Add(6 * time.Minute).UTC().Format(time.RFC3339Nano),
	}, auditDetails(t, entries[0]))
	n, err := s.Tick(at(5*time.Minute + 30*time.Second))
	require.NoError(t, err)
	assert.Zero(t, n, "the missed fires are gone")
	n, err = s.Tick(at(6 * time.Minute))
	require.NoError(t, err)
	assert.Equal(t, 1, n, "and the schedule fires at its next fire")

	before := mustPeriodic(t, db, "digest")
	next, err = SkipMissedFires(at(6*time.Minute+10*time.Second), db, "digest")
	require.NoError(t, err)
	assertSameInstant(t, t0.Add(7*time.Minute), next, "a cursor already ahead is returned")
	assertSameInstant(t, before.UpdatedAt, mustPeriodic(t, db, "digest").UpdatedAt, "and nothing is written")
	assert.Len(t, auditRows(t, db, "digest"), 1, "nor recorded")

	const expr = "*/5 * * * *"
	require.NoError(t, UpsertPeriodic(at(0), db, PeriodicSpec{Slug: "paused", Kind: "test.paused", Cron: expr, Active: true}))
	require.NoError(t, PausePeriodic(WithActor(at(time.Minute), scheduleOperator), db, "paused"))
	next, err = SkipMissedFires(at(22*time.Minute), db, "paused")
	require.NoError(t, err)
	sched, err := parseCron(expr)
	require.NoError(t, err)
	assertSameInstant(t, sched.Next(t0.Add(22*time.Minute)), next, "a cron takes its next match after now")
	row = mustPeriodic(t, db, "paused")
	assertSameInstant(t, next, row.NextRunAt, "the cursor of a paused schedule moves")
	assert.NotNil(t, row.PausedAt, "and the pause holds")
	assert.Equal(t, scheduleOperator.ID, row.PausedByID)
	entries = auditRows(t, db, "paused")
	require.Len(t, entries, 2, "the pause's entry, then the skip's")
	assert.Equal(t, string(AuditFiresSkipped), entries[1].Action)
	assert.Equal(t, string(ActorSystem), entries[1].ActorType, "a skip with no actor is the system's")
	_, err = s.Tick(at(time.Hour))
	require.NoError(t, err)
	assert.Zero(t, jobCount(t, db, "test.paused"), "the paused schedule still does not fire")

	_, err = SkipMissedFires(at(0), db, "ghost")
	require.ErrorIs(t, err, ErrPeriodicNotFound)
	for _, bad := range invalidActors() {
		_, err = SkipMissedFires(WithActor(at(0), bad.actor), db, "digest")
		assertRefusedActor(t, err, bad)
	}
	cursor := mustPeriodic(t, db, "digest").NextRunAt
	hookErr := errors.New("host record failed")
	_, err = SkipMissedFires(WithAuditHook(at(2*time.Hour), func(context.Context, Executor, []AuditEntry) error {
		return hookErr
	}), db, "digest")
	require.ErrorIs(t, err, hookErr)
	assert.Contains(t, err.Error(), `flywheel: skip missed fires "digest"`)
	assertSameInstant(t, cursor, mustPeriodic(t, db, "digest").NextRunAt, "a failing hook moves nothing")
	assert.Len(t, auditRows(t, db, "digest"), 1, "and records nothing")
}

// TestSkipMissedFires runs the skip on SQLite.
func TestSkipMissedFires(t *testing.T) {
	t.Parallel()
	skipMissedFiresSuite(t, newDB(t))
}
