package core

import (
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// decideNow is now in the tests of decideKey, with no occasion to write usedFrom alone
// (keyDecision.mark).
var decideNow = time.Date(2030, 1, 2, 3, 4, 5, 1000, time.UTC)

// in is a time d from decideNow.
func in(d time.Duration) time.Time { return decideNow.Add(d) }

// TestDecideKey goes through the cases one by one. A job is written as its id, which sorts ids as
// they come.
func TestDecideKey(t *testing.T) {
	t.Parallel()
	const ms, s = time.Millisecond, time.Second
	job := func(id string, change ...func(*heldJob)) heldJob {
		j := heldJob{id: id, priority: 100, scheduledAt: in(-time.Minute)}
		for _, c := range change {
			c(&j)
		}
		return j
	}
	due := func(j *heldJob) { j.due = true }
	paused := func(j *heldJob) { j.paused = true }
	expires := func(d time.Duration) func(*heldJob) { return func(j *heldJob) { at := in(d); j.expiresAt = &at } }
	priority := func(p int) func(*heldJob) { return func(j *heldJob) { j.priority = p } }
	since := func(d time.Duration) func(*heldJob) { return func(j *heldJob) { j.scheduledAt = in(d) } }
	starts := func(at ...time.Duration) []time.Duration { return at }

	for name, c := range map[string]struct {
		rule LimitRule
		k    keyFacts
		// batch is 10 when it is zero.
		batch int
		in    []string
		// starts are when they are due, from now: all now when it is nil.
		starts []time.Duration
		wait   []string
		// wake and next are from now, and zero for none.
		wake, next time.Duration
	}{
		"nothing waits": {rule: LimitRule{MaxConcurrent: 2}},
		"a cap leaves what is not in use": {
			rule: LimitRule{MaxConcurrent: 3}, k: keyFacts{used: 1, jobs: []heldJob{job("a"), job("b"), job("c"), job("d")}},
			in: []string{"a", "b"},
		},
		"a full key needs no look, and its due jobs wait for the limit": {
			rule: LimitRule{MaxConcurrent: 1}, k: keyFacts{used: 1, more: true, jobs: []heldJob{job("a", due)}},
			wait: []string{"a"},
		},
		"more places in use than a lowered cap has": {
			rule: LimitRule{MaxConcurrent: 2}, k: keyFacts{used: 5, jobs: []heldJob{job("a", due)}}, wait: []string{"a"},
		},
		"the best go first, held or due": {
			rule: LimitRule{MaxConcurrent: 3}, k: keyFacts{jobs: []heldJob{
				job("late", since(-s)), job("c"), job("b", due), job("first", priority(1), due), job("last", priority(200), due),
			}}, in: []string{"first", "b", "c"}, wait: []string{"last"},
		},
		"a job on a paused queue waits, and needs no look": {
			rule: LimitRule{MaxConcurrent: 2}, k: keyFacts{jobs: []heldJob{job("p", due, paused, priority(1)), job("a")}},
			in: []string{"a"}, wait: []string{"p"},
		},
		"a job somebody has locked is looked for again": {
			rule: LimitRule{MaxConcurrent: 2}, k: keyFacts{more: true, jobs: []heldJob{job("a")}}, in: []string{"a"}, wake: s,
		},
		"an old wake is cleared": {rule: LimitRule{MaxConcurrent: 2}, k: keyFacts{keyMarks: keyMarks{wake: in(-s)}}},
		"no rule lets all in, a batch at a time": {
			k: keyFacts{jobs: []heldJob{job("a", due), job("b", due), job("c", due)}}, batch: 2,
			in: []string{"a", "b"}, wait: []string{"c"}, wake: -1, // at once
		},
		"another pass has looked since": {
			k: keyFacts{woken: true, keyMarks: keyMarks{wake: in(s)}, jobs: []heldJob{job("a")}}, wake: s,
		},
		"another pass has looked and nothing waits": {k: keyFacts{woken: true, jobs: []heldJob{job("a")}}},
		"a rate paces the starts up to two seconds ahead": {
			rule: LimitRule{Rate: 2, Interval: s},
			k:    keyFacts{jobs: []heldJob{job("a", due), job("b", due), job("c", due), job("d", due), job("e", due), job("f", due), job("g", due)}},
			in:   []string{"a", "b", "c", "d", "e"}, starts: starts(0, 500*ms, s, 1500*ms, 2*s),
			wait: []string{"f", "g"}, next: 2500 * ms, wake: 1500 * ms,
		},
		"a rate goes on from the key's next start": {
			rule: LimitRule{Rate: 1, Interval: s}, k: keyFacts{keyMarks: keyMarks{next: in(700 * ms)}, jobs: []heldJob{job("a"), job("b"), job("c")}},
			in: []string{"a", "b"}, starts: starts(700*ms, 1700*ms), next: 2700 * ms, wake: 1700 * ms,
		},
		"a rate whose next start is too far ahead": {
			rule: LimitRule{Rate: 1, Interval: time.Minute}, k: keyFacts{keyMarks: keyMarks{next: in(30 * s)}, jobs: []heldJob{job("a", due)}},
			wait: []string{"a"}, next: 30 * s, wake: 29 * s,
		},
		"a burst after a rest": {
			rule: LimitRule{Rate: 1, Interval: s, Burst: 3},
			k:    keyFacts{keyMarks: keyMarks{next: in(-time.Hour)}, jobs: []heldJob{job("a"), job("b"), job("c"), job("d")}},
			in:   []string{"a", "b", "c", "d"}, starts: starts(0, 0, 0, s), next: 2 * s,
		},
		"what is left of a burst": {
			rule: LimitRule{Rate: 1, Interval: s, Burst: 3},
			k:    keyFacts{keyMarks: keyMarks{next: in(-s)}, jobs: []heldJob{job("a"), job("b"), job("c")}},
			in:   []string{"a", "b", "c"}, starts: starts(0, 0, s), next: 2 * s,
		},
		"no more unclaimed than the burst and two seconds' worth": {
			rule: LimitRule{Rate: 1, Interval: s, Burst: 1},
			k:    keyFacts{unclaimed: 2, jobs: []heldJob{job("a"), job("b")}},
			in:   []string{"a"}, next: s, wake: s,
		},
		"a job that expires before its start takes none": {
			rule: LimitRule{Rate: 1, Interval: s},
			k:    keyFacts{jobs: []heldJob{job("a"), job("b", expires(900*ms)), job("c", expires(1100*ms))}},
			in:   []string{"a", "c"}, starts: starts(0, s), next: 2 * s, wake: s,
		},
		"a job that has expired": {
			rule: LimitRule{MaxConcurrent: 1}, k: keyFacts{jobs: []heldJob{job("a", due, expires(0)), job("b")}},
			in: []string{"b"}, wait: []string{"a"},
		},
		"a cap and a rate, the cap first": {
			rule: LimitRule{MaxConcurrent: 2, Rate: 10, Interval: s},
			k:    keyFacts{used: 1, jobs: []heldJob{job("a"), job("b")}},
			in:   []string{"a"}, next: 100 * ms,
		},
		"a rate without an interval is none": {
			rule: LimitRule{Rate: 5},
			k:    keyFacts{jobs: []heldJob{job("a"), job("b")}},
			in:   []string{"a", "b"},
		},
		"a rate that has been taken away doesn't hold up the next look": {
			k: keyFacts{more: true, keyMarks: keyMarks{next: in(time.Hour)}}, next: 2 * s, wake: s,
		},
		"a next start that a slower rule left": {
			rule: LimitRule{Rate: 1, Interval: s}, k: keyFacts{keyMarks: keyMarks{next: in(time.Hour)}, jobs: []heldJob{job("a")}},
			next: 3 * s, wake: 2 * s,
		},
		"the last start that the rate could have given out": {
			rule: LimitRule{Rate: 1, Interval: s}, k: keyFacts{keyMarks: keyMarks{next: in(3 * s)}, jobs: []heldJob{job("a")}},
			next: 3 * s, wake: 2 * s,
		},
		"a burst that takes longer to rest than can be said": {
			rule: LimitRule{Rate: 1, Interval: 24 * time.Hour, Burst: 200_000},
			k:    keyFacts{jobs: []heldJob{job("a"), job("b")}},
			in:   []string{"a", "b"}, next: 48*time.Hour - math.MaxInt64,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			k := c.k
			k.now, k.rule = decideNow, c.rule
			batch := c.batch
			if batch == 0 {
				batch = 10
			}
			d := decideKey(k, batch)
			var got, waits []string
			var at []time.Duration
			for _, j := range d.in {
				got, at = append(got, j.id), append(at, j.start.Sub(decideNow))
			}
			for _, j := range d.wait {
				waits = append(waits, j.id)
			}
			if c.starts == nil && len(at) > 0 {
				c.starts = make([]time.Duration, len(at))
			}
			assert.Equal(t, c.in, got)
			assert.Equal(t, c.starts, at)
			assert.Equal(t, c.wait, waits)
			assertFromNow(t, max(c.wake, 0), c.wake != 0, d.wake)
			if c.next != 0 {
				assertFromNow(t, c.next, true, d.next)
			}
			assert.Equal(t, !d.wake.Equal(k.wake) || !d.next.Equal(k.next), d.write)
		})
	}
}

// assertFromNow asserts that at is d from decideNow, or no time when it isn't set.
func assertFromNow(t *testing.T, d time.Duration, set bool, at time.Time) {
	t.Helper()
	if !set {
		assert.Zero(t, at)
		return
	}
	assert.Equal(t, d, at.Sub(decideNow))
}

// TestDecideKeyMarksWherePlacesBegin has usedFrom never pass a place in use, and written for its
// own sake now and then alone.
func TestDecideKeyMarksWherePlacesBegin(t *testing.T) {
	t.Parallel()
	k := keyFacts{rule: LimitRule{MaxConcurrent: 2}, used: 1, firstUsed: in(-time.Second), written: in(-time.Minute)}
	wrote := 0
	for i := range 80 {
		k.now = decideNow.Add(time.Duration(i) * time.Microsecond)
		if d := decideKey(k, 10); d.write {
			wrote++
			assert.True(t, d.usedFrom.Equal(k.firstUsed))
		}
	}
	assert.Equal(t, 10, wrote, "one occasion in eight")
	k.now, k.written = decideNow.Add(-time.Microsecond), in(-400*time.Millisecond)
	assert.False(t, decideKey(k, 10).write, "it has just been written")
	k.now, k.usedFrom = decideNow, in(0)
	d := decideKey(k, 10)
	assert.True(t, d.write, "it would hide a place")
	assert.True(t, d.usedFrom.Equal(k.firstUsed))
	k.used, k.usedFrom = 0, in(time.Hour) // as after a clock that went back
	d = decideKey(k, 10)
	assert.True(t, d.write)
	assert.True(t, d.usedFrom.Equal(k.now))
	k.rule = LimitRule{} // a cap may come later
	d = decideKey(k, 10)
	assert.True(t, d.write)
	assert.True(t, d.usedFrom.Equal(k.now))
}

// TestDecideKeyHoldsALongQuota spends a whole month's quota at once: 5,000 starts in 30 days. None is
// left a minute later, and on the 30th day there are as many as 29 days have earned.
func TestDecideKeyHoldsALongQuota(t *testing.T) {
	t.Parallel()
	const quota, month, day = 5000, 30 * 24 * time.Hour, 24 * time.Hour
	k := keyFacts{rule: LimitRule{Rate: quota, Interval: month, Burst: quota}}
	for i := range quota + 1 {
		k.jobs = append(k.jobs, heldJob{id: fmt.Sprintf("%04d", i), scheduledAt: in(-time.Minute)})
	}
	startsAt := func(at time.Duration) int {
		k.now = in(at)
		d := decideKey(k, len(k.jobs))
		k.next = d.next
		return len(d.in)
	}
	require.Equal(t, quota, startsAt(0), "a new key has the whole quota")
	assert.Zero(t, startsAt(time.Minute), "it is spent")
	assert.Equal(t, in(month/quota), k.next, "the next start is one five-thousandth of the month away")
	assert.Equal(t, quota*29/30, startsAt(29*day))
}

// TestDecideKeyIdle has a row go only when a new one would allow no more.
func TestDecideKeyIdle(t *testing.T) {
	t.Parallel()
	rate := LimitRule{Rate: 1, Interval: time.Second, Burst: 10}
	for name, c := range map[string]struct {
		k    keyFacts
		want bool
	}{
		"nothing at all":             {keyFacts{rule: LimitRule{MaxConcurrent: 1}}, true},
		"a place in use":             {keyFacts{rule: LimitRule{MaxConcurrent: 1}, used: 1}, false},
		"a job somebody has locked":  {keyFacts{rule: LimitRule{MaxConcurrent: 1}, more: true}, false},
		"a burst not yet rested":     {keyFacts{rule: rate, keyMarks: keyMarks{next: in(-8 * time.Second)}}, false},
		"a burst that is whole":      {keyFacts{rule: rate, keyMarks: keyMarks{next: in(-9 * time.Second)}}, true},
		"a next start still to come": {keyFacts{keyMarks: keyMarks{next: in(time.Second)}}, false},
	} {
		c.k.now = decideNow
		assert.Equal(t, c.want, decideKey(c.k, 10).idle, name)
	}
}

// naiveKey decides a key in the plainest way, to compare decideKey with: it looks for the best
// job again and again, and keeps the theoretical arrival time of a rate (the end of its burst) in
// the place of the next start. It returns the jobs that get in with their starts, and whether any
// other is left that isn't on a paused queue.
func naiveKey(k keyFacts, batch int) (got []startingJob, left bool) {
	left = k.more
	per, burst := time.Duration(0), max(k.rule.Burst, 1)
	if k.rule.Rate > 0 {
		per = k.rule.Interval / time.Duration(k.rule.Rate)
	}
	if last := k.now.Add(2 * time.Second); k.next.Add(-per).After(last) {
		k.next = last.Add(per) // no start was later than that
	}
	arrival := k.next.Add(time.Duration(burst) * per) // when the burst is used up
	arrival = arrival.Add(-per)
	free := map[string]heldJob{}
	for _, j := range k.jobs {
		if !j.paused {
			free[j.id] = j
		}
	}
	for len(free) > 0 {
		var best *heldJob
		for _, j := range free {
			if best == nil || j.priority < best.priority || j.priority == best.priority && (j.scheduledAt.Before(best.scheduledAt) ||
				j.scheduledAt.Equal(best.scheduledAt) && j.id < best.id) {
				best = &j
			}
		}
		delete(free, best.id)
		if arrival.Before(k.now) {
			arrival = k.now
		}
		start := k.now
		for per > 0 && arrival.Sub(start) > time.Duration(burst-1)*per {
			start = arrival.Add(-time.Duration(burst-1) * per)
		}
		unclaimed := k.unclaimed + len(got)
		switch {
		case k.rule.MaxConcurrent > 0 && k.used+len(got)+1 > k.rule.MaxConcurrent,
			len(got)+1 > batch,
			start.After(k.now.Add(2 * time.Second)),
			per > 0 && float64(unclaimed+1) > float64(burst)+2*float64(time.Second)*float64(k.rule.Rate)/float64(k.rule.Interval),
			best.expiresAt != nil && start.Compare(*best.expiresAt) >= 0:
			left = true
		default:
			got = append(got, startingJob{heldJob: *best, start: start})
			arrival = arrival.Add(per)
		}
	}
	return got, left
}

// TestDecideKeyAgreesWithANaiveModel compares the two over random keys.
func TestDecideKeyAgreesWithANaiveModel(t *testing.T) {
	t.Parallel()
	pick := func(r *rand.Rand, v ...int) int { return v[r.IntN(len(v))] }
	for seed := range uint64(50_000) {
		r := rand.New(rand.NewPCG(seed, 7)) //nolint:gosec // a test's
		around := func(d time.Duration) time.Time {
			return in(time.Duration(r.Int64N(int64(2*d))) - d).Truncate(time.Microsecond)
		}
		k := keyFacts{
			now:  decideNow,
			rule: LimitRule{MaxConcurrent: pick(r, 0, 0, 1, 2, 5, 50), Burst: pick(r, 0, 1, 2, 10)},
			used: pick(r, 0, 1, 2, 5, 60), unclaimed: pick(r, 0, 0, 1, 3, 20), more: r.IntN(4) == 0, woken: r.IntN(8) == 0,
		}
		if r.IntN(2) == 0 {
			k.rule.Rate, k.rule.Interval = pick(r, 1, 3, 10, 1000), time.Duration(pick(r, 1, 7, 60))*time.Second
		}
		if r.IntN(3) > 0 {
			k.next = around(time.Duration(pick(r, 1, 5, 100)) * time.Second)
		}
		if r.IntN(2) == 0 {
			k.wake = around(time.Second)
		}
		for i := range r.IntN(12) {
			j := heldJob{
				id: fmt.Sprint(i), priority: pick(r, 1, 100, 100, 100), scheduledAt: in(-time.Duration(r.IntN(3)) * time.Second),
				due: r.IntN(2) == 0, paused: r.IntN(6) == 0,
			}
			if r.IntN(4) == 0 {
				at := around(3 * time.Second)
				j.expiresAt = &at
			}
			k.jobs = append(k.jobs, j)
		}
		batch := pick(r, 1, 3, 10)
		d := decideKey(k, batch)
		if k.woken && (k.wake.IsZero() || k.wake.After(k.now)) {
			require.Equal(t, keyDecision{keyMarks: k.keyMarks}, d, "seed %d", seed)
			continue
		}
		want, left := naiveKey(k, batch)
		require.Equal(t, want, d.in, "seed %d: %+v", seed, k)

		// Every due job gets in or waits for the limit, and no other is written.
		for _, j := range k.jobs {
			in := slices.ContainsFunc(d.in, func(a startingJob) bool { return a.id == j.id })
			waits := slices.ContainsFunc(d.wait, func(p heldJob) bool { return p.id == j.id })
			require.Equal(t, j.due && !in, waits, "seed %d, job %s", seed, j.id)
		}
		// The key has a next look whenever one is needed, in time, and none otherwise.
		full := k.rule.MaxConcurrent > 0 && k.used+len(d.in) >= k.rule.MaxConcurrent
		require.Equal(t, left && !full, !d.wake.IsZero(), "seed %d: %+v", seed, k)
		if !d.wake.IsZero() {
			require.False(t, d.wake.Before(k.now), "seed %d", seed)
			latest := in(time.Second)
			if k.rule.Rate > 0 {
				latest = maxTime(latest, d.next.Add(-time.Second))
			}
			require.False(t, d.wake.After(latest), "seed %d", seed)
		}
	}
}

// TestDecideKeyLeavesNoJobBehind lives through the life of random keys: jobs come due, run for a
// while and end, and the key is decided when a job ends, when one comes due, and at its wake, and
// at no other time. No more than the cap run at once, the starts keep to the rate, and all jobs
// get to run.
func TestDecideKeyLeavesNoJobBehind(t *testing.T) {
	t.Parallel()
	for seed := range uint64(3000) {
		r := rand.New(rand.NewPCG(seed, 11)) //nolint:gosec // a test's
		rule := LimitRule{MaxConcurrent: r.IntN(4), Burst: r.IntN(4)}
		if r.IntN(2) == 0 {
			rule.Rate, rule.Interval = 1+r.IntN(20), time.Second
		}
		type life struct {
			heldJob

			start, end time.Time
		}
		var (
			coming, waiting, running []life
			starts                   []time.Time
			marks                    keyMarks
			now                      = decideNow
			jobs                     = 1 + r.IntN(40)
			batch                    = 1 + r.IntN(5)
		)
		for i := range jobs {
			coming = append(coming, life{heldJob: heldJob{id: fmt.Sprint(i), due: true, scheduledAt: in(time.Duration(r.IntN(3000)) * time.Millisecond)}})
		}
		for step := 0; len(coming)+len(waiting)+len(running) > 0; step++ {
			// What happens next: a job comes due, one ends, or the key wakes.
			next := time.Time{}
			sooner := func(at time.Time) {
				if next.IsZero() || at.Before(next) {
					next = at
				}
			}
			for _, j := range coming {
				sooner(j.scheduledAt)
			}
			for _, j := range running {
				sooner(j.end)
			}
			if !marks.wake.IsZero() {
				sooner(marks.wake)
			}
			require.False(t, next.IsZero(), "seed %d: %d jobs wait, and nobody looks", seed, len(waiting))
			require.Less(t, step, 5000, "seed %d: no end", seed)
			now = maxTime(now, next)

			k := keyFacts{now: now, keyMarks: marks, rule: rule}
			running = slices.DeleteFunc(running, func(j life) bool { return !j.end.After(now) })
			for _, j := range running {
				k.unclaimed += map[bool]int{true: 1}[j.start.After(now)]
			}
			k.used = len(running)
			for _, j := range coming {
				if !j.scheduledAt.After(now) {
					k.jobs = append(k.jobs, j.heldJob)
				}
			}
			coming = slices.DeleteFunc(coming, func(j life) bool { return !j.scheduledAt.After(now) })
			// Of those that were held before, it is shown no more than it could take, and now and
			// then one less, as when somebody has locked it.
			shown := min(len(waiting), batch+1)
			if shown > 0 && r.IntN(5) == 0 {
				shown--
			}
			for _, j := range waiting[:shown] {
				k.jobs = append(k.jobs, j.heldJob)
			}
			k.more = shown < len(waiting)

			d := decideKey(k, batch)
			marks = d.keyMarks
			for _, j := range d.wait {
				j.due = false
				waiting = append(waiting, life{heldJob: j})
			}
			for _, a := range d.in {
				waiting = slices.DeleteFunc(waiting, func(j life) bool { return j.id == a.id })
				running = append(running, life{heldJob: a.heldJob, start: a.start, end: a.start.Add(time.Duration(1+r.IntN(900)) * time.Millisecond)})
				starts = append(starts, a.start)
			}
			if rule.MaxConcurrent > 0 {
				require.LessOrEqual(t, len(running), rule.MaxConcurrent, "seed %d", seed)
			}
		}
		require.Len(t, starts, jobs, "seed %d", seed)
		if per, _ := rule.pace(); per > 0 {
			for i := range starts { // in any stretch of time, the burst and what the rate allows
				for j := i; j < len(starts); j++ {
					allowed := max(rule.Burst, 1) + int(starts[j].Sub(starts[i])/per)
					require.LessOrEqual(t, j-i+1, allowed, "seed %d", seed)
				}
			}
		}
	}
}
