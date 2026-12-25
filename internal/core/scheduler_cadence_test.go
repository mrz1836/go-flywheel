package core

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// interleaver runs call, which reads a definition and then writes it, on db, and
// commits change, another writer's, after call has read the definition and before
// it writes it. It returns what call returned.
type interleaver func(t *testing.T, db *testDB, call, change func(ex Executor) error) error

// changeBefore is the interleaver that runs change just before the first
// statement of call that begins with prefix.
func changeBefore(prefix string) interleaver {
	return func(t *testing.T, db *testDB, call, change func(Executor) error) error {
		t.Helper()
		calling := db.session()
		var changed atomic.Bool
		hookStatements(t, calling, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if !strings.HasPrefix(normalizeSQL(query), prefix) || changed.Swap(true) {
				return nil
			}
			return change(db)
		}})
		err := call(calling)
		assert.True(t, changed.Load(), "the change ran inside the call")
		return err
	}
}

// periodicUpdatePrefix is how an update of job_periodics begins, as
// normalizeSQL renders it.
const periodicUpdatePrefix = "UPDATE job_periodics"

// cadenceChangeSuite changes a definition while a tick fires it. A tick writes
// a cursor it computed from the row it loaded, so over a cadence stored since
// it must write none: an hourly schedule made daily would fire again within the
// hour, and one made hourly would wait out the day. It covers both writes, the
// one that records a fire and the one of a tick whose buckets all collided.
func cadenceChangeSuite(t *testing.T, db *testDB, during interleaver) {
	t.Helper()
	t0 := periodicClock()
	at := pauseClock(t0)
	const changedAt = 70 * time.Second
	daily := time.Date(2026, 4, 7, 4, 30, 0, 0, t0.Location())
	minutely := PeriodicSpec{Every: time.Minute}
	everyMinute := PeriodicSpec{Cron: "* * * * *"}

	for i, tc := range []struct {
		name     string
		from, to PeriodicSpec
		want     time.Time
	}{
		{"an interval to another", minutely, PeriodicSpec{Every: time.Hour}, t0.Add(changedAt + time.Hour)},
		{"an interval to a cron", minutely, PeriodicSpec{Cron: "30 4 * * *"}, daily},
		{"a cron to another", everyMinute, PeriodicSpec{Cron: "30 4 * * *"}, daily},
		{"a cron to an interval", everyMinute, PeriodicSpec{Every: time.Hour}, t0.Add(changedAt + time.Hour)},
		{
			"new args on the same cadence, so the tick moves the cursor",
			minutely,
			PeriodicSpec{Every: time.Minute, ArgsTemplate: []byte(`{"v":2}`)},
			t0.Add(2 * time.Minute),
		},
	} {
		for _, collided := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, bucket collided %t", tc.name, collided), func(t *testing.T) {
				slug := fmt.Sprintf("cadence.%d.%t", i, collided)
				from, to := tc.from, tc.to
				from.Slug, from.Kind, from.Active = slug, slug, true
				to.Slug, to.Kind, to.Active = slug, slug, true
				require.NoError(t, UpsertPeriodic(at(0), db, from))
				if collided {
					due := mustPeriodic(t, db, slug).NextRunAt
					n, err := tickingScheduler(t, db).Tick(at(time.Minute))
					require.NoError(t, err)
					require.Equal(t, 1, n)
					setNextRunAt(t, db, slug, due)
				}

				var n int
				require.NoError(t, during(t, db,
					func(db Executor) (err error) {
						n, err = tickingScheduler(t, db).Tick(at(changedAt))
						return err
					},
					func(ex Executor) error { return UpsertPeriodic(at(changedAt), ex, to) }))
				assert.Equal(t, collided, n == 0, "the tick enqueued the bucket unless its job was there")

				row := mustPeriodic(t, db, slug)
				assertSameInstant(t, tc.want, row.NextRunAt, "the next fire is the stored cadence's")
				assert.Equal(t, to.Cron, deref(row.CronExpr))
				assert.Len(t, decodeFires(row.RecentJobs), 1, "the fire is remembered whatever the cadence")
				assert.NotNil(t, row.LastEnqueuedAt)
				assert.EqualValues(t, 1, jobCount(t, db, slug))
			})
		}
	}
}

// TestTickDuringACadenceChangeKeepsTheNewNextRun commits the change between the
// tick's read and its write, from the tick's own job insert.
func TestTickDuringACadenceChangeKeepsTheNewNextRun(t *testing.T) {
	t.Parallel()
	cadenceChangeSuite(t, newDB(t), changeBefore("INSERT INTO jobs "))
}

// upsertDuringAChangeSuite changes a definition between an upsert's read of it
// and the upsert's update. The upsert is the last writer, so the row ends as if
// it had come after the change: its own cadence, with a next fire that fits. An
// upsert that went by the row it read would find its cadence unchanged and leave
// the other's next fire, a day away, on a definition that says every minute.
func upsertDuringAChangeSuite(t *testing.T, db *testDB, during interleaver) {
	t.Helper()
	t0 := periodicClock()
	at := pauseClock(t0)
	const upsertedAt = 10 * time.Second
	for i, tc := range []struct {
		name         string
		mine, theirs PeriodicSpec
		want         time.Time
	}{
		{
			"an interval over another",
			PeriodicSpec{Every: time.Minute},
			PeriodicSpec{Every: 24 * time.Hour},
			t0.Add(upsertedAt + time.Minute),
		},
		{
			"an interval over a cron",
			PeriodicSpec{Every: time.Minute},
			PeriodicSpec{Cron: "30 4 * * *"},
			t0.Add(upsertedAt + time.Minute),
		},
		{
			"a cron over another",
			PeriodicSpec{Cron: "* * * * *"},
			PeriodicSpec{Cron: "30 4 * * *"},
			time.Date(2026, 4, 6, 10, 16, 0, 0, t0.Location()),
		},
		{
			"new args on the same cadence, so the next fire stays",
			PeriodicSpec{Every: time.Minute},
			PeriodicSpec{Every: time.Minute, ArgsTemplate: []byte(`{"v":2}`)},
			t0.Add(time.Minute),
		},
	} {
		for name, upsert := range map[string]func(ex Executor, spec PeriodicSpec) error{
			"UpsertPeriodic": func(ex Executor, spec PeriodicSpec) error { return UpsertPeriodic(at(upsertedAt), ex, spec) },
			"start-up apply": func(ex Executor, spec PeriodicSpec) error {
				s := declaringScheduler(t, ex, &captureHandler{}, 0, spec)
				s.applyDeclaredPeriodics(at(upsertedAt))
				if s.hasPendingPeriodics() {
					return errors.New("the apply did not land")
				}
				return nil
			},
		} {
			t.Run(tc.name+", "+name, func(t *testing.T) {
				slug := fmt.Sprintf("upsert.%d.%s", i, name)
				mine, theirs := tc.mine, tc.theirs
				mine.Slug, mine.Kind, mine.Active = slug, "mine", true
				theirs.Slug, theirs.Kind, theirs.Active = slug, "theirs", true
				require.NoError(t, UpsertPeriodic(at(0), db, mine))

				require.NoError(t, during(t, db,
					func(ex Executor) error { return upsert(ex, mine) },
					func(ex Executor) error { return UpsertPeriodic(at(upsertedAt), ex, theirs) }))
				row := mustPeriodic(t, db, slug)
				assert.Equal(t, "mine", row.Kind)
				assert.Equal(t, mine.Cron, deref(row.CronExpr))
				assert.Equal(t, int(mine.Every.Seconds()), deref(row.IntervalSeconds))
				assertSameInstant(t, tc.want, row.NextRunAt, "the next fire is this cadence's")
			})
		}
	}
}

// TestUpsertDuringACadenceChangeFitsItsNextFire commits the change just before
// the upsert's update.
func TestUpsertDuringACadenceChangeFitsItsNextFire(t *testing.T) {
	t.Parallel()
	upsertDuringAChangeSuite(t, newDB(t), changeBefore(periodicUpdatePrefix))
}

// concurrentUpsertsSuite has two writers upsert the same definitions at once,
// each at its own cadence, over and over. Whichever came last on a definition,
// the row's next fire is the one of the row's cadence.
func concurrentUpsertsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := concurrentDB(t, open)
	t0 := periodicClock()
	ctx := pauseClock(t0)(0)
	const definitions, rounds = 10, 10
	cadences := []time.Duration{time.Minute, 24 * time.Hour}
	for round := range rounds {
		var wg sync.WaitGroup
		errs := make([]error, len(cadences))
		for i, every := range cadences {
			wg.Go(func() {
				for d := range definitions {
					errs[i] = errors.Join(errs[i], UpsertPeriodic(ctx, db,
						PeriodicSpec{Slug: fmt.Sprintf("race-%d", d), Kind: "test.race", Every: every, Active: true}))
				}
			})
		}
		wg.Wait()
		require.NoError(t, errors.Join(errs...))
		assert.EqualValues(t, definitions, requireNextFiresFit(t, db, t0, round))
	}
}

// requireNextFiresFit fails unless every definition, each written at t0, fires
// next one of its own intervals after t0. It returns how many there are.
func requireNextFiresFit(t *testing.T, db Executor, t0 time.Time, round int) int {
	t.Helper()
	views, err := ListPeriodics(context.Background(), db)
	require.NoError(t, err)
	for _, v := range views {
		require.True(t, v.NextRunAt.Equal(t0.Add(time.Duration(v.IntervalSeconds)*time.Second)),
			"round %d: %s, every %ds, fires next at %s, counted from %s", round, v.Slug, v.IntervalSeconds, v.NextRunAt, t0)
	}
	return len(views)
}

func TestConcurrentUpsertsAgreeOnTheNextFire(t *testing.T) {
	t.Parallel()
	concurrentUpsertsSuite(t, sqliteOpener)
}

// TestUpsertPeriodicGivesUpOnARowThatKeepsChanging changes the cadence before
// every update an upsert sends, so none ever matches: the upsert ends with an
// error that says so, and with the context's when that ends first.
func TestUpsertPeriodicGivesUpOnARowThatKeepsChanging(t *testing.T) {
	t.Parallel()
	mine := declaredSpec("a")
	keepChanging := func(t *testing.T, each func(updates int)) *testDB {
		t.Helper()
		db := newDB(t)
		require.NoError(t, UpsertPeriodic(context.Background(), db, mine))
		upserting := db.session()
		updates := 0
		hookStatements(t, upserting, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if !strings.HasPrefix(normalizeSQL(query), periodicUpdatePrefix) {
				return nil
			}
			updates++
			each(updates)
			theirs := mine
			theirs.Kind, theirs.Every = "test.theirs", time.Hour+time.Duration(updates)*time.Second
			return UpsertPeriodic(context.Background(), db, theirs)
		}})
		return upserting
	}

	t.Run("after a bounded number of rounds", func(t *testing.T) {
		t.Parallel()
		updates := 0
		db := keepChanging(t, func(n int) { updates = n })
		err := UpsertPeriodic(context.Background(), db, mine)
		require.ErrorContains(t, err, `flywheel: upsert periodic "a": not written in 100 tries: other writers kept changing it`)
		assert.Equal(t, upsertPeriodicRounds, updates)
		assert.Equal(t, "test.theirs", mustPeriodic(t, db, "a").Kind)
	})

	t.Run("when its context ends", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		updates := 0
		db := keepChanging(t, func(n int) {
			if updates = n; n == 3 {
				cancel()
			}
		})
		require.ErrorIs(t, UpsertPeriodic(ctx, db, mine), context.Canceled)
		assert.Equal(t, 3, updates)
	})
}

// TestUpsertPeriodicGivesUpOnARowItCannotWrite proves an upsert whose write can
// never land ends too, with an error that names what may stand in its way.
func TestUpsertPeriodicGivesUpOnARowItCannotWrite(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ stored, obstruct, writes string }{
		"another unique index refuses the insert": {
			"Report", `CREATE UNIQUE INDEX host_slug ON job_periodics (lower(slug))`, periodicInsertPrefix,
		},
		"the cron is stored as a blob": {
			"report", `UPDATE job_periodics SET cron_expr = CAST(cron_expr AS BLOB)`, periodicUpdatePrefix,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			ctx := context.Background()
			spec := PeriodicSpec{Slug: tc.stored, Kind: "test.report", Cron: "0 9 * * *", Active: true}
			require.NoError(t, UpsertPeriodic(ctx, db, spec))
			mustExec(t, db, tc.obstruct)

			writes := 0
			hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if strings.HasPrefix(normalizeSQL(query), tc.writes) {
					writes++
				}
				return nil
			}})
			spec.Slug = "report"
			err := UpsertPeriodic(ctx, db, spec)
			require.ErrorContains(t, err, `flywheel: upsert periodic "report": not written in 100 tries`)
			require.ErrorContains(t, err, "another unique index on job_periodics refuses it")
			require.ErrorContains(t, err, "stored in another form")
			assert.Equal(t, upsertPeriodicRounds, writes)
		})
	}
}
