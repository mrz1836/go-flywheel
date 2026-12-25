package core

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"
	_ "time/tzdata" // the zone database, so the tests run on a host without one

	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// utc parses "2006-01-02 15:04" as a UTC time.
func utc(t testing.TB, text string) time.Time {
	t.Helper()
	at, err := time.Parse("2006-01-02 15:04", text)
	require.NoError(t, err)
	return at
}

// texts formats times for a failure message that can be read.
func texts(times []time.Time) []string {
	out := make([]string, len(times))
	for i, at := range times {
		out[i] = at.Format(time.RFC3339Nano)
	}
	return out
}

// clockChange is a stretch of time around one change of a zone's clocks, and
// what some crons fire in it. Its times are UTC.
type clockChange struct {
	name  string
	zone  string
	after string // the stretch starts just after this time
	until string // and ends at this one, which it includes
	day   string // the UTC date the fires fall on
	crons []cronFires
}

// cronFires is a cron and its fires in a clockChange, as UTC times of its day.
type cronFires struct {
	expr  string
	times []string
}

// clockChanges is what a cron does when the clocks change: an hour forward and
// back, a half hour forward and back, a change at midnight, one that takes a
// whole day, and days near a change that the change itself doesn't touch.
//
//nolint:gochecknoglobals // shared table
var clockChanges = []clockChange{
	{
		name: "New York goes back, 01:00-02:00 repeats at 06:00Z", zone: "America/New_York",
		after: "2026-11-01 03:59", until: "2026-11-01 09:00", day: "2026-11-01",
		crons: []cronFires{
			{"30 1 * * *", []string{"05:30"}},
			{"0 1,2 * * *", []string{"05:00", "07:00"}},
			{"0 */2 * * *", []string{"04:00", "07:00", "09:00"}},
			{"*/15 1 * * *", []string{"05:00", "05:15", "05:30", "05:45"}},
			{"30 * * * *", []string{"04:30", "05:30", "06:30", "07:30", "08:30"}},
		},
	},
	{
		name: "New York goes forward, 02:00-03:00 is skipped at 07:00Z", zone: "America/New_York",
		after: "2026-03-08 04:59", until: "2026-03-08 08:59", day: "2026-03-08",
		crons: []cronFires{
			{"0 2 * * *", []string{"07:00"}},
			{"30 2 * * *", []string{"07:00"}},
			{"0 1,2 * * *", []string{"06:00", "07:00"}},
			{"0 2,3 * * *", []string{"07:00"}},
			{"0 */2 * * *", []string{"05:00", "07:00", "08:00"}},
			{"*/15 2 * * *", []string{"07:00"}},
			{"30 * * * *", []string{"05:30", "06:30", "07:30", "08:30"}},
		},
	},
	{
		name: "Lord Howe goes forward, 02:00-02:30 is skipped at 15:30Z", zone: "Australia/Lord_Howe",
		after: "2026-10-03 13:00", until: "2026-10-03 17:00", day: "2026-10-03",
		crons: []cronFires{
			{"0 2 * * *", []string{"15:30"}},
			{"15 2 * * *", []string{"15:30"}},
			{"0 * * * *", []string{"13:30", "14:30", "16:00", "17:00"}},
			{"*/15 * * * *", []string{
				"13:15", "13:30", "13:45", "14:00", "14:15", "14:30", "14:45", "15:00",
				"15:15", "15:30", "15:45", "16:00", "16:15", "16:30", "16:45", "17:00",
			}},
		},
	},
	{
		name: "Lord Howe goes back, 01:30-02:00 repeats at 15:00Z", zone: "Australia/Lord_Howe",
		after: "2026-04-04 13:00", until: "2026-04-04 16:00", day: "2026-04-04",
		crons: []cronFires{
			{"45 1 * * *", []string{"14:45"}},
			{"0 2 * * *", []string{"15:30"}},
			{"30 * * * *", []string{"13:30", "14:30", "15:00", "16:00"}},
		},
	},
	{
		name: "Santiago goes forward, 00:00-01:00 is skipped at 04:00Z", zone: "America/Santiago",
		after: "2026-09-06 03:00", until: "2026-09-06 09:00", day: "2026-09-06",
		crons: []cronFires{
			{"@daily", []string{"04:00"}},
			{"0 0 * * *", []string{"04:00"}},
			{"30 0 * * 0", []string{"04:00"}},
			{"0 */6 * * *", []string{"04:00", "09:00"}},
		},
	},
	{
		name: "Santiago goes back, 23:00-24:00 repeats at 03:00Z", zone: "America/Santiago",
		after: "2026-04-05 01:00", until: "2026-04-05 05:00", day: "2026-04-05",
		crons: []cronFires{
			{"30 23 * * *", []string{"02:30"}},
			{"0 0 * * *", []string{"04:00"}},
		},
	},
	{
		name: "the Azores go back, 00:00-01:00 repeats at 01:00Z", zone: "Atlantic/Azores",
		after: "2026-10-24 23:30", until: "2026-10-25 03:00", day: "2026-10-25",
		crons: []cronFires{
			{"@daily", []string{"00:00"}},
			{"@hourly", []string{"00:00", "01:00", "02:00", "03:00"}},
		},
	},
	{
		name: "the Azores go forward, 00:00-01:00 is skipped at 01:00Z", zone: "Atlantic/Azores",
		after: "2026-03-28 23:30", until: "2026-03-29 03:00", day: "2026-03-29",
		crons: []cronFires{
			{"@daily", []string{"01:00"}},
			{"@hourly", []string{"00:00", "01:00", "02:00", "03:00"}},
		},
	},
	{
		name: "a Sunday in Beirut whose midnight is skipped", zone: "Asia/Beirut",
		after: "2018-03-24 12:00", until: "2018-03-26 00:00", day: "2018-03-25",
		crons: []cronFires{{"0 9 * * 0", []string{"06:00"}}},
	},
	{
		name: "the first hours of that Sunday, which starts at 22:00Z", zone: "Asia/Beirut",
		after: "2018-03-24 12:00", until: "2018-03-24 23:59", day: "2018-03-24",
		crons: []cronFires{{"0 * * * 0", []string{"22:00", "23:00"}}},
	},
	{
		name: "a month in Santiago that starts from a skipped midnight", zone: "America/Santiago",
		after: "2021-09-05 00:00", until: "2021-10-05 00:00", day: "2021-10-04",
		crons: []cronFires{{"0 9 4 * *", []string{"12:00"}}},
	},
	{
		name: "Apia skips 30 December 2011, at 10:00Z", zone: "Pacific/Apia",
		after: "2011-12-28 00:00", until: "2012-01-02 00:00", day: "2011-12-30",
		crons: []cronFires{{"0 9 30 12 *", []string{"10:00"}}},
	},
}

// eachClockChange runs test on every cron of clockChanges, each in a subtest of
// its own: expr with its zone, the stretch it covers, and its fires in it.
func eachClockChange(t *testing.T, test func(t *testing.T, expr string, after, until time.Time, want []time.Time)) {
	t.Helper()
	for _, change := range clockChanges {
		for _, c := range change.crons {
			t.Run(change.name+": "+c.expr, func(t *testing.T) {
				want := make([]time.Time, len(c.times))
				for i, clock := range c.times {
					want[i] = utc(t, change.day+" "+clock)
				}
				test(t, "CRON_TZ="+change.zone+" "+c.expr, utc(t, change.after), utc(t, change.until), want)
			})
		}
	}
}

// TestCronFiresAcrossClockChanges proves what PeriodicSpec.Cron promises when
// the clocks change: a time that is skipped fires once, when the gap ends, a
// time that repeats fires the first time only, and a schedule that runs in every
// hour follows real time.
func TestCronFiresAcrossClockChanges(t *testing.T) {
	t.Parallel()
	eachClockChange(t, func(t *testing.T, expr string, after, until time.Time, want []time.Time) {
		requireReturns(t, func() {
			spec := PeriodicSpec{Cron: expr}
			got := make([]time.Time, 0, len(want))
			at, err := nextFireAfter(spec, after)
			for ; err == nil && !at.After(until); at, err = nextFireAfter(spec, at) {
				got = append(got, at)
			}
			assert.NoError(t, err)
			assert.Equal(t, texts(want), texts(got), "in the zone of the time it is asked from: UTC")
		})
	})
}

// TestCronClassByHours proves which crons follow real time and which name
// wall-clock times: only the set of hours counts, not how it is written, and no
// other field plays a part.
func TestCronClassByHours(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name     string
		exprs    []string
		realTime bool
	}{
		{name: "every hour", realTime: true, exprs: []string{
			"0 * * * *", "0 */1 * * *", "0 0-23 * * *", "0 0/1 * * *", "0 0-11,12-23 * * *", "@hourly",
			"0 * * * 0", "30 * 1 1 *", "CRON_TZ=America/New_York */15 * * * *",
		}},
		{name: "some hours", exprs: []string{
			"0 2 * * *", "0 1,2 * * *", "0 0-22 * * *", "0 */2 * * *", "0 0-22/2 * * *", "0 1-23/2 * * *", "*/15 2 * * *",
			"@daily", "@midnight", "@weekly", "@monthly", "@yearly", "@annually", "TZ=America/New_York * 0-6 * * *",
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			for _, expr := range tc.exprs {
				schedule, err := parseCron(expr)
				require.NoError(t, err)
				require.IsType(t, &wallSchedule{}, schedule, expr)
				assert.Equal(t, tc.realTime, schedule.(*wallSchedule).realTime, expr)
			}
		})
	}
	schedule, err := parseCron("CRON_TZ=America/New_York @every 90m")
	require.NoError(t, err)
	assert.Equal(t, cron.Every(90*time.Minute), schedule, "an interval is neither, and stays the library's")
}

// TestOnlyACronThatNamesNoZoneTakesTheClocks proves the zone comes from the
// expression alone: a cron with no prefix has none of its own, and one with a
// prefix keeps the zone it names, the process's included, whatever time it is
// asked from. A program may make time.Local any zone it likes, UTC for one, so a
// named zone is never taken for no zone because it is the same as time.Local.
func TestOnlyACronThatNamesNoZoneTakesTheClocks(t *testing.T) {
	t.Parallel()
	for expr, want := range map[string]*time.Location{
		"0 9 * * *":               nil,
		"@daily":                  nil,
		"CRON_TZ=UTC 0 9 * * *":   time.UTC,
		"TZ=UTC @daily":           time.UTC,
		"CRON_TZ= 0 9 * * *":      time.UTC,
		"CRON_TZ=Local 0 9 * * *": time.Local,
	} {
		schedule, err := parseCron(expr)
		require.NoError(t, err)
		parsed, ok := schedule.(*wallSchedule)
		require.True(t, ok)
		assert.True(t, parsed.loc == want, expr)
	}

	asked := utc(t, "2026-01-15 00:00").In(zoneFor(t, "Asia/Kathmandu"))
	next, err := nextFireAfter(PeriodicSpec{Cron: "CRON_TZ=Local 0 9 * * *"}, asked)
	require.NoError(t, err)
	assert.Equal(t, 9, next.In(time.Local).Hour(), "09:00 in the process's zone, not %s", next)
}

// matchesWall reports whether spec's fields select wall, a wall-clock minute
// written as a UTC time. Like the parser's own rule, a day has to match both of
// its fields when either is a star, and one of them otherwise.
func matchesWall(spec *cron.SpecSchedule, wall time.Time) bool {
	const star = 1 << 63
	has := func(field uint64, value int) bool { return field>>uint(value)&1 == 1 }
	if !has(spec.Minute, wall.Minute()) || !has(spec.Hour, wall.Hour()) || !has(spec.Month, int(wall.Month())) {
		return false
	}
	dom, dow := has(spec.Dom, wall.Day()), has(spec.Dow, int(wall.Weekday()))
	if spec.Dom&star != 0 || spec.Dow&star != 0 {
		return dom && dow
	}
	return dom || dow
}

// realMinute is one minute of real time and what a zone's clock shows then. Wall
// times are written as UTC times.
type realMinute struct {
	at    time.Time
	clock time.Time   // the wall time on the clock
	first []time.Time // the wall times this minute reaches first: none in a repeated hour, the skipped ones too after a gap
}

// realMinutes reads loc's clock at every minute from from through to.
func realMinutes(loc *time.Location, from, to time.Time) []realMinute {
	var (
		minutes []realMinute
		reached time.Time // the latest wall time the clock has shown
	)
	for at := from; !at.After(to); at = at.Add(time.Minute) {
		local := at.In(loc)
		m := realMinute{at: at, clock: time.Date(
			local.Year(), local.Month(), local.Day(), local.Hour(), local.Minute(), 0, 0, time.UTC,
		)}
		if len(minutes) == 0 {
			reached = m.clock.Add(-time.Minute)
		}
		for reached.Before(m.clock) {
			reached = reached.Add(time.Minute)
			m.first = append(m.first, reached)
		}
		minutes = append(minutes, m)
	}
	return minutes
}

// firesByMinute lists the minutes that spec fires at, by looking at each: every
// minute whose clock matches for a spec that selects all 24 hours, and every
// minute that is the first to reach a matching wall time for any other.
func firesByMinute(spec *cron.SpecSchedule, minutes []realMinute) []time.Time {
	const allHours = 1<<24 - 1
	var fires []time.Time
	for _, m := range minutes {
		walls := m.first
		if spec.Hour&allHours == allHours {
			walls = []time.Time{m.clock}
		}
		if slices.ContainsFunc(walls, func(wall time.Time) bool { return matchesWall(spec, wall) }) {
			fires = append(fires, m.at)
		}
	}
	return fires
}

// clockChangesOf finds every moment in year at which loc's offset changes.
func clockChangesOf(loc *time.Location, year int) []time.Time {
	offset := func(at time.Time) int {
		_, seconds := at.In(loc).Zone()
		return seconds
	}
	var changes []time.Time
	end := time.Date(year+1, 1, 1, 0, 0, 0, 0, time.UTC)
	for hour := time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC); hour.Before(end); hour = hour.Add(time.Hour) {
		if offset(hour) == offset(hour.Add(time.Hour)) {
			continue
		}
		at := hour
		for offset(at) == offset(hour) {
			at = at.Add(time.Minute)
		}
		changes = append(changes, at)
	}
	return changes
}

// compactWinamac is America/Indiana/Winamac from 2007 on, in the form that some
// zone databases ship and others don't: the changes are listed up to the last
// one off the zone's yearly rule, two hours forward on 11 March 2007, and the
// rule covers the rest.
func compactWinamac(t testing.TB) *time.Location {
	t.Helper()
	header := func(counts ...uint32) []byte {
		h := append([]byte("TZif2"), make([]byte, 15)...)
		for _, n := range counts {
			h = binary.BigEndian.AppendUint32(h, n)
		}
		return h
	}
	period := func(hours int32, daylight, name byte) []byte {
		return append(binary.BigEndian.AppendUint32(nil, uint32(hours*3600)), daylight, name)
	}
	file := slices.Concat(
		header(0, 0, 0, 0, 0, 0), // the 32-bit half, which nothing reads
		header(0, 0, 0, 1, 2, 8), // one change, two periods, eight bytes of names
		binary.BigEndian.AppendUint64(nil, uint64(utc(t, "2007-03-11 08:00").Unix())), []byte{1},
		period(-6, 0, 0), period(-4, 1, 4), []byte("CST\x00EDT\x00"),
		[]byte("\nEST5EDT,M3.2.0,M11.1.0\n"),
	)
	loc, err := time.LoadLocationFromTZData("compact Winamac", file)
	require.NoError(t, err)
	return loc
}

// TestCronNextMatchesBruteForce holds Next to a count of every minute, for fifty
// crons and sixty hours around each clock change: they fire at the same moments,
// and Next gives the first later one whatever moment it is asked from. It asks
// from every minute within ninety of the change, from one in seventeen
// elsewhere, and from a nanosecond on each side of each fire.
func TestCronNextMatchesBruteForce(t *testing.T) {
	t.Parallel()
	const (
		around = 30 * time.Hour
		near   = 90 * time.Minute
	)
	type zoneChanges struct {
		loc *time.Location
		at  []time.Time
	}
	zones := []zoneChanges{
		// A change that isn't on the yearly rule the zone follows from then on.
		{loc: zoneFor(t, "America/Indiana/Winamac"), at: []time.Time{utc(t, "2007-03-11 08:00")}},
		{loc: compactWinamac(t), at: []time.Time{utc(t, "2007-03-11 08:00")}},
		// A whole day is skipped.
		{loc: zoneFor(t, "Pacific/Apia"), at: []time.Time{utc(t, "2011-12-30 10:00")}},
		// The zone's name changes, and its offset doesn't.
		{loc: zoneFor(t, "Europe/Istanbul"), at: []time.Time{utc(t, "2016-09-06 21:00")}},
	}
	for _, zone := range []string{
		"America/New_York", "America/Santiago", "America/Sao_Paulo", "Asia/Beirut",
		"Atlantic/Azores", "Australia/Lord_Howe", "Europe/Berlin", "Pacific/Chatham",
	} {
		loc := zoneFor(t, zone)
		changes := append(clockChangesOf(loc, 2018), clockChangesOf(loc, 2026)...)
		require.GreaterOrEqual(t, len(changes), 2, "%s changes its clocks", zone)
		zones = append(zones, zoneChanges{loc: loc, at: changes})
	}

	var exprs []string
	for _, times := range []string{
		"0 *", "*/20 *", "30 1", "15 2", "0 0", "45 23", "0 */2", "30 1-23/2", "0,50 1-3", "5 0-22",
	} {
		for _, days := range []string{"* * *", "* * 0", "30 * *", "1,15 * 0", "*/2 3,9-12 *"} {
			exprs = append(exprs, times+" "+days)
		}
	}

	for _, zone := range zones {
		t.Run(zone.loc.String(), func(t *testing.T) {
			t.Parallel()
			for _, change := range zone.at {
				minutes := realMinutes(zone.loc, change.Add(-around), change.Add(around))
				last := minutes[len(minutes)-1].at
				for _, expr := range exprs {
					schedule, err := parseCron(expr)
					require.NoError(t, err)
					parsed, ok := schedule.(*wallSchedule)
					require.True(t, ok)
					fires := firesByMinute(&parsed.wall, minutes)

					// check asks for the first fire after from, which is fires[later],
					// or one beyond the counted minutes. The cron names no zone, so it
					// takes from's.
					check := func(from time.Time, later int) {
						got := schedule.Next(from.In(zone.loc))
						if later == len(fires) {
							require.True(t, got.After(last), "%s from %s: %s, and no minute fires", expr, from, got)
							return
						}
						require.True(t, got.Equal(fires[later]), "%s from %s: %s, not %s", expr, from, got, fires[later])
					}
					later := 0
					for i, m := range minutes {
						if later < len(fires) && !fires[later].After(m.at) {
							check(m.at.Add(-time.Nanosecond), later)
							later++
							check(m.at.Add(time.Nanosecond), later)
						}
						if m.at.Sub(change).Abs() <= near || i%17 == 0 {
							check(m.at, later)
						}
					}
				}
			}
		})
	}
}

// tickAcrossClockChangesSuite proves a schedule enqueues one job on the night the
// clocks change, with two Schedulers and no election between them, each ticking
// every fifteen minutes at the same moment: at the first 01:30 when it comes
// twice, and at 03:00 when 02:00 doesn't come. A cron that names no zone does the
// same on a clock in that zone.
func tickAcrossClockChangesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	newYork := zoneFor(t, "America/New_York")
	for _, night := range []struct {
		name, cron, from, next string
		bucket                 string // the fire, in Unix seconds, as the job's key has it
	}{
		{name: "goes-back", cron: "30 1 * * *", from: "2026-11-01 04:00", bucket: "1793511000", next: "2026-11-02 06:30"},
		{name: "goes-forward", cron: "0 2 * * *", from: "2026-03-08 05:00", bucket: "1772953200", next: "2026-03-09 06:00"},
	} {
		t.Run(night.name, func(t *testing.T) {
			t.Parallel()
			db := concurrentDB(t, open)
			from := utc(t, night.from).In(newYork)
			schedules := map[string]string{"zoned": "CRON_TZ=America/New_York " + night.cron, "plain": night.cron}
			for slug, expr := range schedules {
				require.NoError(t, UpsertPeriodic(fixedClockCtx(from), db, PeriodicSpec{Slug: slug, Kind: slug, Cron: expr, Active: true}))
			}
			schedulers := make([]*Scheduler, 2)
			for i := range schedulers {
				schedulers[i] = newSchedulerCfg(t, SchedulerConfig{
					DB: db, Client: NewClient(db), Driver: driverForTest(t, db), Election: ElectionOff,
				})
			}

			for elapsed := time.Duration(0); elapsed <= 6*time.Hour; elapsed += 15 * time.Minute {
				var wg sync.WaitGroup
				errs := make([]error, len(schedulers))
				for i, s := range schedulers {
					wg.Go(func() { _, errs[i] = s.Tick(fixedClockCtx(from.Add(elapsed))) })
				}
				wg.Wait()
				require.NoError(t, errors.Join(errs...))
			}

			for slug := range schedules {
				keys := queryStringList(t, db,
					`SELECT unique_key FROM jobs WHERE kind = $1 AND deleted_at IS NULL ORDER BY scheduled_at`, slug)
				assert.Equal(t, []string{slug + "@" + night.bucket}, keys)
				assertSameInstant(t, utc(t, night.next), mustPeriodic(t, db, slug).NextRunAt, slug+" fires next the day after")
			}
		})
	}
}

// TestTickAcrossClockChanges runs the two nights on a SQLite WAL file, whose
// writers wait for each other.
func TestTickAcrossClockChanges(t *testing.T) {
	t.Parallel()
	tickAcrossClockChangesSuite(t, sqliteOpener)
}

// TestResumeInTheRepeatedHour proves a resume and a skip made at the second
// 01:10 of a night move a 01:30 schedule to the next day: the first 01:30 has
// been, and the second is no fire.
func TestResumeInTheRepeatedHour(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	before, repeated := fixedClockCtx(utc(t, "2026-10-31 12:00")), fixedClockCtx(utc(t, "2026-11-01 06:10"))
	want := utc(t, "2026-11-02 06:30")
	for _, slug := range []string{"resumed", "skipped"} {
		require.NoError(t, UpsertPeriodic(before, db, PeriodicSpec{
			Slug: slug, Kind: "k", Cron: "CRON_TZ=America/New_York 30 1 * * *", Active: true,
		}))
		assertSameInstant(t, utc(t, "2026-11-01 05:30"), mustPeriodic(t, db, slug).NextRunAt, slug)
	}

	require.NoError(t, PausePeriodic(before, db, "resumed"))
	require.NoError(t, ResumePeriodic(repeated, db, "resumed"))
	assertSameInstant(t, want, mustPeriodic(t, db, "resumed").NextRunAt, "a resume")

	next, err := SkipMissedFires(repeated, db, "skipped")
	require.NoError(t, err)
	assertSameInstant(t, want, next, "a skip")
	assertSameInstant(t, want, mustPeriodic(t, db, "skipped").NextRunAt, "a skip's cursor")
}

// TestCatchUpAcrossAClockChange proves a Scheduler that was down while the clocks
// went forward replays each day it missed once: 02:00 New York time, and the end
// of the gap on the day that has no 02:00.
func TestCatchUpAcrossAClockChange(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	require.NoError(t, UpsertPeriodic(fixedClockCtx(utc(t, "2026-03-06 00:00")), db, PeriodicSpec{
		Slug: "nightly", Kind: "k", Cron: "CRON_TZ=America/New_York 0 2 * * *", Active: true,
	}))
	back := fixedClockCtx(utc(t, "2026-03-10 12:00"))
	for range 2 {
		_, err := newScheduler(t, db).Tick(back)
		require.NoError(t, err)
	}

	var fired []time.Time
	for _, job := range loadJobs(t, db, `kind = $1 AND deleted_at IS NULL ORDER BY scheduled_at`, "k") {
		fired = append(fired, job.ScheduledAt.UTC())
	}
	assert.Equal(t, []string{
		"2026-03-06T07:00:00Z", "2026-03-07T07:00:00Z", "2026-03-08T07:00:00Z", "2026-03-09T06:00:00Z", "2026-03-10T06:00:00Z",
	}, texts(fired))
	assertSameInstant(t, utc(t, "2026-03-11 06:00"), mustPeriodic(t, db, "nightly").NextRunAt, "the next fire")
}

// TestCronBucketsKeepTheLatestAcrossAClockChange proves a capped list of missed
// fires is the end of the whole list, though it is found by looking back from
// now and not from the cursor: with now at every ten minutes around both of New
// York's changes, so that the look back starts before, inside and after a
// repeated or a skipped hour.
func TestCronBucketsKeepTheLatestAcrossAClockChange(t *testing.T) {
	t.Parallel()
	for _, change := range []string{"2026-11-01 06:00", "2026-03-08 07:00"} {
		for _, expr := range []string{"0,30 1-3 * * *", "30 * * * *"} {
			t.Run(expr+" at "+change, func(t *testing.T) {
				t.Parallel()
				expr, at := "CRON_TZ=America/New_York "+expr, utc(t, change)
				cursor, err := nextFireAfter(PeriodicSpec{Cron: expr}, at.Add(-48*time.Hour))
				require.NoError(t, err)
				for now := at.Add(-4 * time.Hour); !now.After(at.Add(4 * time.Hour)); now = now.Add(10 * time.Minute) {
					all, next, err := cronBuckets(t.Context(), expr, cursor, now, 0)
					require.NoError(t, err)
					for limit := 1; limit <= 3; limit++ {
						require.Greater(t, len(all), limit)
						got, gotNext, err := cronBuckets(t.Context(), expr, cursor, now, limit)
						require.NoError(t, err)
						require.Equal(t, texts(all[len(all)-limit:]), texts(got), "the last %d at %s", limit, now)
						require.Equal(t, next, gotNext, "the next fire at %s", now)
					}
				}
			})
		}
	}
}

// TestTickFiresAStoredCursorAsItIs proves a tick takes a cursor it finds in the
// database for a fire, though the schedule would no longer choose it, as one from
// an earlier release can be: the second 01:30 of a night fires once and the
// schedule goes on from there, and a cursor already past a skipped 02:00 stays
// where it is.
func TestTickFiresAStoredCursorAsItIs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, cron, cursor, from, next string
		keys                           []string
	}{
		{
			name: "a repeated time", cron: "30 1 * * *", cursor: "2026-11-01 06:30", from: "2026-11-01 05:45",
			keys: []string{"nightly@1793514600"}, next: "2026-11-02 06:30",
		},
		{
			name: "past a skipped time", cron: "0 2 * * *", cursor: "2026-03-09 06:00", from: "2026-03-08 06:00",
			next: "2026-03-09 06:00",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			from := utc(t, tc.from)
			require.NoError(t, UpsertPeriodic(fixedClockCtx(from), db, PeriodicSpec{
				Slug: "nightly", Kind: "k", Cron: "CRON_TZ=America/New_York " + tc.cron, Active: true,
			}))
			setNextRunAt(t, db, "nightly", utc(t, tc.cursor))

			sched := newScheduler(t, db)
			for elapsed := time.Duration(0); elapsed <= 12*time.Hour; elapsed += 15 * time.Minute {
				_, err := sched.Tick(fixedClockCtx(from.Add(elapsed)))
				require.NoError(t, err)
			}
			assert.Equal(t, tc.keys, queryStringList(t, db,
				`SELECT unique_key FROM jobs WHERE kind = $1 AND deleted_at IS NULL ORDER BY scheduled_at`, "k"))
			assertSameInstant(t, utc(t, tc.next), mustPeriodic(t, db, "nightly").NextRunAt, "the next fire")
		})
	}
}

// TestPreviewAgreesWithTheTick proves NextPeriodicFires lists the fires a tick
// then makes, across every clock change.
func TestPreviewAgreesWithTheTick(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	sched := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), BackfillCap: MaxNextFires})
	eachClockChange(t, func(t *testing.T, expr string, after, until time.Time, want []time.Time) {
		slug := t.Name()
		require.NoError(t, UpsertPeriodic(fixedClockCtx(after), db, PeriodicSpec{Slug: slug, Kind: slug, Cron: expr, Active: true}))
		defer func() { require.NoError(t, DeletePeriodic(t.Context(), db, slug)) }()

		preview, err := NextPeriodicFires(periodicViewFromRow(mustPeriodic(t, db, slug)), after, len(want)+1)
		require.NoError(t, err)
		require.Len(t, preview, len(want)+1)
		assert.Equal(t, texts(want), texts(preview[:len(want)]), "the preview")

		_, err = sched.Tick(fixedClockCtx(until))
		require.NoError(t, err)
		var fired []time.Time
		for _, job := range loadJobs(t, db, `kind = $1 AND deleted_at IS NULL ORDER BY scheduled_at`, slug) {
			fired = append(fired, job.ScheduledAt.UTC())
		}
		assert.Equal(t, texts(want), texts(fired), "the tick")
		assertSameInstant(t, preview[len(want)], mustPeriodic(t, db, slug).NextRunAt, "the fire after those")
	})
}

// TestEveryCronKeepsItsGrid proves the preview, a resume and a skip put an
// "@every" cron's next fire where a tick does: on whole intervals from its
// cursor, cut to a whole second, whatever its zone's clocks do, and one interval
// after now when it has no cursor. The ticks that follow make the fires the
// preview listed.
func TestEveryCronKeepsItsGrid(t *testing.T) {
	t.Parallel()
	const fraction = 200 * time.Millisecond
	for _, tc := range []struct {
		name, cron  string
		cursor, now time.Time
		want        string
	}{
		{
			name: "a cursor in the past", cron: "@every 90m", want: "2026-01-05 07:30",
			cursor: utc(t, "2026-01-05 00:00"), now: utc(t, "2026-01-05 07:10"),
		},
		{
			name: "a zone whose clocks went back since", cron: "CRON_TZ=America/New_York @every 90m", want: "2026-11-01 07:40",
			cursor: utc(t, "2026-11-01 00:10"), now: utc(t, "2026-11-01 07:00"),
		},
		{
			name: "a cursor with a fraction of a second", cron: "@every 90m", want: "2026-01-05 07:30",
			cursor: utc(t, "2026-01-05 00:00").Add(fraction), now: utc(t, "2026-01-05 07:10"),
		},
		{
			name: "a cursor still ahead", cron: "@every 90m", want: "2026-01-05 08:15",
			cursor: utc(t, "2026-01-05 08:15"), now: utc(t, "2026-01-05 07:10"),
		},
		{
			name: "no cursor", cron: "@every 90m", want: "2026-01-05 08:40",
			now: utc(t, "2026-01-05 07:10").Add(fraction),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			sched, now, want := newScheduler(t, db), fixedClockCtx(tc.now), utc(t, tc.want)
			slugs := []string{"ticked", "resumed", "skipped"}
			for _, slug := range slugs {
				require.NoError(t, UpsertPeriodic(now, db, PeriodicSpec{Slug: slug, Kind: slug, Cron: tc.cron, Active: true}))
				setNextRunAt(t, db, slug, tc.cursor)
			}

			preview, err := NextPeriodicFires(periodicViewFromRow(mustPeriodic(t, db, "ticked")), tc.now, 4)
			require.NoError(t, err)
			require.Len(t, preview, 4)
			assertSameInstant(t, want, preview[0], "the preview")
			require.NoError(t, PausePeriodic(now, db, "resumed"))
			require.NoError(t, ResumePeriodic(now, db, "resumed"))
			assertSameInstant(t, want, mustPeriodic(t, db, "resumed").NextRunAt, "a resume")
			next, err := SkipMissedFires(now, db, "skipped")
			require.NoError(t, err)
			assertSameInstant(t, want, next, "a skip")
			_, err = sched.Tick(now)
			require.NoError(t, err)
			assertSameInstant(t, want, mustPeriodic(t, db, "ticked").NextRunAt, "a tick")

			for _, at := range preview {
				_, err = sched.Tick(fixedClockCtx(at))
				require.NoError(t, err)
			}
			for _, slug := range slugs {
				var fired []time.Time
				for _, job := range loadJobs(t, db, `kind = $1 AND scheduled_at > $2 AND deleted_at IS NULL ORDER BY scheduled_at`, slug, tc.now) {
					fired = append(fired, job.ScheduledAt.UTC())
				}
				assert.Equal(t, texts(preview), texts(fired), slug)
			}
		})
	}
}

// TestCronWithAZoneAndNoFieldsIsRefused proves an expression that is a zone and
// nothing else, or that sets its fields apart from the zone with tabs, is a
// malformed one like any other, wherever it is read.
func TestCronWithAZoneAndNoFieldsIsRefused(t *testing.T) {
	t.Parallel()
	const hint = `expected a space and a schedule after the zone, as in "CRON_TZ=UTC 0 9 * * *"`
	for _, expr := range []string{"CRON_TZ=UTC", "TZ=America/New_York", "CRON_TZ=", "CRON_TZ=UTC\t0\t9\t*\t*\t*"} {
		t.Run(expr, func(t *testing.T) {
			t.Parallel()
			want := fmt.Sprintf("flywheel: parse cron %q: %s", expr, hint)
			require.NotPanics(t, func() {
				err := PeriodicSpec{Slug: "s", Kind: "k", Cron: expr}.validate()
				require.ErrorIs(t, err, ErrValidation)
				require.ErrorIs(t, err, errCronZoneAlone, "and what the parser said is beneath it")
				assert.EqualError(t, err, want)
				_, err = NextPeriodicFires(PeriodicView{Cron: expr}, utc(t, "2026-01-01 00:00"), 1)
				require.ErrorIs(t, err, ErrValidation)
				assert.EqualError(t, err, want)
			})
		})
	}
}

// TestCronReturnsOnTheLastDayOfALeapYear proves a cron finds its next fire from
// 31 December of a leap year in a zone that follows a yearly rule by then, when
// some releases of Go report that the zone's offset ended in the past.
func TestCronReturnsOnTheLastDayOfALeapYear(t *testing.T) {
	t.Parallel()
	asked := utc(t, "2028-12-31 12:00").In(compactWinamac(t))
	for expr, want := range map[string]string{
		"0 2 * * *": "2029-01-01 07:00",
		"0 * * * *": "2028-12-31 13:00",
	} {
		t.Run(expr, func(t *testing.T) {
			t.Parallel()
			requireReturns(t, func() {
				next, err := nextFireAfter(PeriodicSpec{Cron: expr}, asked)
				assert.NoError(t, err)
				assertSameInstant(t, utc(t, want), next, "the next fire")
			})
		})
	}
}

// TestIntervalBucketsGuardsAndBounds pins the closed-form skip-ahead: a
// non-positive interval and a start after now do no work, a normal run returns
// exactly the missed fires and the next, and a run past the cap keeps only the
// most recent limit while still reporting the true next fire.
func TestIntervalBucketsGuardsAndBounds(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Minute) }

	t.Run("non-positive interval does no work", func(t *testing.T) {
		t.Parallel()
		buckets, next := intervalBuckets(t0, 0, at(60), 5)
		assert.Empty(t, buckets, "a zero interval has no valid schedule and cannot loop")
		assert.Equal(t, t0, next)
	})
	t.Run("start after now has no missed fire", func(t *testing.T) {
		t.Parallel()
		buckets, next := intervalBuckets(at(60), 60, t0, 5)
		assert.Empty(t, buckets)
		assert.Equal(t, at(60), next, "the first fire is start itself, still in the future")
	})
	t.Run("under the cap returns every missed fire", func(t *testing.T) {
		t.Parallel()
		buckets, next := intervalBuckets(t0, 60, at(3), 10)
		assert.Equal(t, []time.Time{t0, at(1), at(2), at(3)}, buckets)
		assert.Equal(t, at(4), next, "the next fire is strictly after now")
	})
	t.Run("past the cap keeps only the most recent limit", func(t *testing.T) {
		t.Parallel()
		buckets, next := intervalBuckets(t0, 60, at(60), 10)
		require.Len(t, buckets, 10, "allocation is bounded by limit, not the 61-fire history")
		assert.Equal(t, at(51), buckets[0], "the oldest kept fire is now-limit+1")
		assert.Equal(t, at(60), buckets[9], "the newest kept fire is the one at now")
		assert.Equal(t, at(61), next)
	})
	t.Run("a non-positive limit is unbounded", func(t *testing.T) {
		t.Parallel()
		buckets, next := intervalBuckets(t0, 60, at(3), 0)
		assert.Equal(t, []time.Time{t0, at(1), at(2), at(3)}, buckets)
		assert.Equal(t, at(4), next)
	})
	t.Run("a start's fraction of a second and its zone are kept", func(t *testing.T) {
		t.Parallel()
		zone := time.FixedZone("ahead", 3600)
		later := func(n int) time.Time { return at(n).Add(500 * time.Millisecond).In(zone) }
		buckets, next := intervalBuckets(later(0), 60, at(2).Add(200*time.Millisecond), 10)
		assert.Equal(t, []time.Time{later(0), later(1)}, buckets, "the third is due 300ms after now")
		assert.Equal(t, later(2), next)
	})
}

// TestCronBucketsRingBufferBounds pins the ring-buffer cap: the unbounded branch
// returns every missed fire, a capped run keeps only the most recent limit in
// order, and a malformed expression is surfaced.
func TestCronBucketsRingBufferBounds(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Minute) }

	t.Run("a non-positive limit returns every fire", func(t *testing.T) {
		t.Parallel()
		buckets, next, err := cronBuckets(context.Background(), "* * * * *", t0, at(3), 0)
		require.NoError(t, err)
		assert.Equal(t, []time.Time{t0, at(1), at(2), at(3)}, buckets)
		assert.Equal(t, at(4), next)
	})
	t.Run("a cap keeps only the most recent limit, in order", func(t *testing.T) {
		t.Parallel()
		buckets, next, err := cronBuckets(context.Background(), "* * * * *", t0, at(3), 2)
		require.NoError(t, err)
		assert.Equal(t, []time.Time{at(2), at(3)}, buckets, "the two most recent fires, oldest first")
		assert.Equal(t, at(4), next, "next is the true next fire, not one the ring dropped")
	})
	t.Run("a limit above the fire count returns them all", func(t *testing.T) {
		t.Parallel()
		buckets, _, err := cronBuckets(context.Background(), "* * * * *", t0, at(3), 10)
		require.NoError(t, err)
		assert.Equal(t, []time.Time{t0, at(1), at(2), at(3)}, buckets)
	})
	t.Run("a malformed expression is surfaced", func(t *testing.T) {
		t.Parallel()
		_, parseErr := cron.ParseStandard("not a cron")
		require.Error(t, parseErr)
		_, _, err := cronBuckets(context.Background(), "not a cron", t0, at(3), 10)
		require.EqualError(t, err, `jobs: parse cron "not a cron": `+parseErr.Error())
	})
}
