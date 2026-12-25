package core

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

// errCronZoneAlone reports a cron expression that names a zone with no space
// after it: nothing at all, or fields set apart by tabs.
var errCronZoneAlone = errors.New(`expected a space and a schedule after the zone, as in "CRON_TZ=UTC 0 9 * * *"`)

// parseCron parses a standard cron expression into the schedule PeriodicSpec.Cron
// describes. Every path that reads an expression parses it here, so they all
// agree on when it fires. An error is the library's own, its text unchanged,
// except for a zone with no space after it, on which the library panics.
func parseCron(expr string) (cron.Schedule, error) {
	_, named := cronTimeZone(expr)
	if named && !strings.Contains(expr, " ") {
		return nil, errCronZoneAlone
	}
	schedule, err := cron.ParseStandard(expr)
	if err != nil {
		return nil, err
	}
	spec, ok := schedule.(*cron.SpecSchedule)
	if !ok {
		// "@every 90m" is an interval, which no clock change touches.
		return schedule, nil
	}
	const allHours = 1<<24 - 1
	s := &wallSchedule{wall: *spec, realTime: spec.Hour&allHours == allHours}
	s.wall.Location = time.UTC
	if named {
		// The library reports no zone as time.Local, which a program can set to a
		// zone the expression names, so the prefix tells them apart.
		s.loc = spec.Location
	}
	return s, nil
}

// cronTimeZone returns the zone a cron expression names with a CRON_TZ= or TZ=
// prefix — the text between the "=" and the first space, as the cron parser
// reads it — and whether it has such a prefix at all.
func cronTimeZone(expr string) (zone string, named bool) {
	for _, prefix := range []string{"CRON_TZ=", "TZ="} {
		if rest, ok := strings.CutPrefix(expr, prefix); ok {
			zone, _, _ = strings.Cut(rest, " ")
			return zone, true
		}
	}
	return "", false
}

// nextFireAfter returns the first fire time strictly after now for spec.
func nextFireAfter(spec PeriodicSpec, now time.Time) (time.Time, error) {
	if spec.Every > 0 {
		return now.Add(spec.Every), nil
	}
	schedule, err := parseCron(spec.Cron)
	if err != nil {
		return time.Time{}, fmt.Errorf("flywheel: parse cron %q: %w", spec.Cron, err)
	}
	next, err := nextCronMatch(schedule, spec.Cron, now)
	if err != nil {
		return time.Time{}, fmt.Errorf("flywheel: %w", err)
	}
	return next, nil
}

// nextCronMatch returns the first fire strictly after t of schedule, parsed from
// expr, or an error when there is none within five years. The schedule reports
// that as the zero time, which is before every other: stored as a next_run_at it
// is always due, and a loop up to now never gets past it.
func nextCronMatch(schedule cron.Schedule, expr string, t time.Time) (time.Time, error) {
	next := schedule.Next(t)
	if next.IsZero() {
		return time.Time{}, fmt.Errorf("cron %q matches no time within five years", expr)
	}
	return next, nil
}

// resumedNextRun is the next_run_at a resume writes for row at now: row's own
// next_run_at when it is still after now, else the first fire strictly after
// now on row's schedule.
func resumedNextRun(row jobPeriodicRow, now time.Time) (time.Time, error) {
	if row.NextRunAt.After(now) {
		return row.NextRunAt, nil
	}
	switch {
	case row.IntervalSeconds != nil && *row.IntervalSeconds > 0:
		if row.NextRunAt.IsZero() {
			// No fire was ever computed, so there is no phase to keep.
			return now.Add(time.Duration(*row.IntervalSeconds) * time.Second), nil
		}
		_, next := intervalBuckets(row.NextRunAt, *row.IntervalSeconds, now, 1)
		return next, nil
	case row.CronExpr != nil && *row.CronExpr != "":
		schedule, err := parseCron(*row.CronExpr)
		if err != nil {
			return time.Time{}, fmt.Errorf("parse cron %q: %w", *row.CronExpr, err)
		}
		if _, next, ok := everyBuckets(schedule, row.NextRunAt, now, 1); ok && !row.NextRunAt.IsZero() {
			return next, nil
		}
		return nextCronMatch(schedule, *row.CronExpr, now)
	default:
		return time.Time{}, fmt.Errorf("%w: %q", errPeriodicNoSchedule, row.Slug)
	}
}

// intervalBuckets returns the missed fire times of a fixed-interval schedule
// from start through now (capped at the most recent limit), and the first fire
// time strictly after now.
//
// A fixed interval has a closed form, so the most recent limit fires are found
// by arithmetic rather than by materializing the whole missed-fire history: a
// stale next_run_at with a tight interval (a definition reactivated after a
// pause, clock skew) could otherwise allocate millions of time.Time in one
// fire(). Allocation here is bounded by limit (or by the fire count when limit
// is unbounded).
func intervalBuckets(start time.Time, intervalSeconds int, now time.Time, limit int) ([]time.Time, time.Time) {
	// A non-positive interval has no valid schedule; guarding it also forecloses a
	// zero-interval infinite loop. start after now means no fire is yet due, so the
	// first (and next) fire is start itself with no missed buckets.
	if intervalSeconds <= 0 || start.After(now) {
		return nil, start
	}
	// at(k) == start + k*interval, in whole seconds: a time.Duration holds only
	// 292 years, and a cursor may be older. n is the largest k with at(k) <= now,
	// so the missed fires are k in [0, n] and nextRun is k == n+1. Skip directly to
	// the most recent limit of them.
	at := func(k int64) time.Time {
		return time.Unix(start.Unix()+k*int64(intervalSeconds), int64(start.Nanosecond())).In(start.Location())
	}
	elapsed := now.Unix() - start.Unix()
	if now.Nanosecond() < start.Nanosecond() {
		elapsed--
	}
	n := elapsed / int64(intervalSeconds)
	first := int64(0)
	if limit > 0 && n+1 > int64(limit) {
		first = n + 1 - int64(limit)
	}
	buckets := make([]time.Time, 0, n-first+1)
	for k := first; k <= n; k++ {
		buckets = append(buckets, at(k))
	}
	return buckets, at(n + 1)
}

// everyBuckets is intervalBuckets for an "@every" cron, and reports false for any
// other. Such a cron matches no clock: its fires count from the cursor start, as an
// interval's do, but from start cut to a whole second, since the parser's own fires
// fall on one.
func everyBuckets(schedule cron.Schedule, start, now time.Time, limit int) (buckets []time.Time, next time.Time, ok bool) {
	every, ok := schedule.(cron.ConstantDelaySchedule)
	if !ok {
		return nil, time.Time{}, false
	}
	buckets, next = intervalBuckets(start.Truncate(time.Second), int(every.Delay/time.Second), now, limit)
	return buckets, next, true
}

// cronBuckets returns the missed fire times of a cron schedule from start
// through now (capped at the most recent limit), and the first fire time
// strictly after now. start is treated as a valid fire time.
//
// Cron has no closed form, so its fires are found by walking them, and only the
// most recent limit are wanted. A cursor can be far in the past (a schedule
// reactivated after a year, clock skew), with millions of fires since, so the
// walk starts an hour before now and reaches back twice as far each time until
// it holds limit fires or arrives at start: the cost is that of the fires
// returned and not of the ones missed. A non-positive limit walks them all. The
// walk ends when ctx does, and an expression that matches no time is an error,
// not a loop.
func cronBuckets(ctx context.Context, expr string, start, now time.Time, limit int) ([]time.Time, time.Time, error) {
	schedule, err := parseCron(expr)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("jobs: parse cron %q: %w", expr, err)
	}
	if buckets, next, ok := everyBuckets(schedule, start, now, limit); ok {
		return buckets, next, nil
	}
	for window := time.Hour; ; window *= 2 {
		from := now.Add(-window)
		whole := limit <= 0 || !from.After(start) || window > cronWindowMax
		first := start
		if !whole {
			if first, err = nextCronMatch(schedule, expr, from); err != nil {
				return nil, time.Time{}, fmt.Errorf("jobs: %w", err)
			}
		}
		buckets, next, err := walkCron(ctx, schedule, expr, first, now, limit)
		if err != nil {
			return nil, time.Time{}, fmt.Errorf("jobs: %w", err)
		}
		if whole || len(buckets) == limit {
			return buckets, next, nil
		}
	}
}

// cronWindowMax is how far back cronBuckets looks before it walks from the
// cursor itself: near a century, short of what a time.Duration holds.
const cronWindowMax = 100 * 365 * 24 * time.Hour

// walkCron returns the fires of schedule from first, a fire, through now, the
// most recent limit of them when it is positive, and the one after now.
func walkCron(
	ctx context.Context, schedule cron.Schedule, expr string, first, now time.Time, limit int,
) ([]time.Time, time.Time, error) {
	var fires []time.Time
	t := first
	for !t.After(now) {
		if err := ctx.Err(); err != nil {
			return nil, time.Time{}, err
		}
		if limit > 0 && len(fires) == 2*limit {
			// Only the last limit are kept, so memory stays bounded by limit.
			fires = append(fires[:0], fires[limit:]...)
		}
		fires = append(fires, t)
		var err error
		if t, err = nextCronMatch(schedule, expr, t); err != nil {
			return nil, time.Time{}, err
		}
	}
	if limit > 0 && len(fires) > limit {
		fires = slices.Clone(fires[len(fires)-limit:])
	}
	return fires, t, nil
}

// wallSchedule is a parsed cron expression whose fires survive a change of the
// zone's clocks (see PeriodicSpec.Cron).
//
// The library steps along real time, so in the zone itself it misses a time that
// is skipped, finds a repeated one twice, and loses a whole day whose midnight is
// skipped, even for a cron of every hour. Here it only ever sees wall times,
// each written as a UTC time with the wall clock's digits: UTC's clocks never
// change, so its answers are right, and turning a wall time into an instant is
// left to this type.
type wallSchedule struct {
	wall     cron.SpecSchedule // the parsed fields, with Location set to UTC
	loc      *time.Location    // the zone the expression names; nil means the zone of the time passed in
	realTime bool              // the hour field selects all 24 hours
}

// Next returns the first fire strictly after t, in t's location, or the zero time
// when there is none within five years. A walk lists the same fires wherever it
// starts.
func (s *wallSchedule) Next(t time.Time) time.Time {
	loc := s.loc
	if loc == nil {
		loc = t.Location()
	}
	next := s.nextWallClock
	if s.realTime {
		next = s.nextRealTime
	}
	fire := next(t.In(loc))
	if fire.IsZero() {
		return fire
	}
	return fire.In(t.Location())
}

// nextWallClock is Next for a schedule that names wall-clock times, each of which
// fires once.
func (s *wallSchedule) nextWallClock(t time.Time) time.Time {
	offset, _ := offsetAt(t)
	wall := t.Add(offset).UTC()
	for {
		if wall = s.wall.Next(wall); wall.IsZero() {
			return wall
		}
		// In a repeated hour, a wall time still to come has fired already, the
		// first time around.
		if fire := instantOf(wall, t.Location()); fire.After(t) {
			return fire
		}
	}
}

// nextRealTime is Next for a schedule that follows real time, which fires whenever
// the clock matches. While the offset holds, wall time and real time run
// together, so it asks once in each period until a match falls inside it.
func (s *wallSchedule) nextRealTime(t time.Time) time.Time {
	offset, end := offsetAt(t)
	wall := s.wall.Next(t.Add(offset).UTC())
	for !wall.IsZero() {
		fire := wall.Add(-offset)
		if end.IsZero() || fire.Before(end) {
			return fire
		}
		// The next period's first moment can match, and the library looks
		// strictly after the time it is given.
		t = end
		offset, end = offsetAt(t)
		wall = s.wall.Next(t.Add(offset - time.Nanosecond).UTC())
	}
	return wall
}

// instantOf returns the instant the wall time wall stands for in loc: the first
// of the two when it repeats, and the first moment after the gap when it is
// skipped. It compares offsets rather than ask time.Date, which doesn't say which
// offset it uses for such a time.
func instantOf(wall time.Time, loc *time.Location) time.Time {
	// No zone's offset in the zone database reaches 24 hours, so this is before any
	// instant wall can stand for.
	at := wall.Add(-24 * time.Hour).In(loc)
	for {
		offset, end := offsetAt(at)
		fire := wall.Add(-offset)
		switch {
		case fire.Before(at):
			// The clock went past wall as this period began.
			return at
		case end.IsZero() || fire.Before(end):
			return fire
		}
		at = end
	}
}

// offsetAt returns the offset of at's zone at at, and the end of the period it
// holds for, the zero time when it has none. The period's start isn't returned
// because ZoneBounds can report it too early, where a zone's last listed change
// isn't on the yearly rule that follows it.
func offsetAt(at time.Time) (offset time.Duration, end time.Time) {
	_, seconds := at.Zone()
	_, end = at.ZoneBounds()
	if !end.IsZero() && !end.After(at) {
		// Go before 1.26.12 and 1.27.5 reports an end in the past on 31 December
		// of a leap year, and a walk from period to period would never move on.
		end = at.Add(24 * time.Hour)
	}
	return time.Duration(seconds) * time.Second, end
}
