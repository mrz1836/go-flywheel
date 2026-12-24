package core

import (
	"errors"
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
