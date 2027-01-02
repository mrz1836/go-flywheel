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

// decideNow is now in the tests of settleKey, with no occasion to write usedFrom alone
// (keyDecision.mark).
var decideNow = time.Date(2030, 1, 2, 3, 4, 5, 1000, time.UTC)

// in is a time d from decideNow.
func in(d time.Duration) time.Time { return decideNow.Add(d) }

// TestSettleKey goes through the cases one by one. A job is written as its id, which sorts ids as
// they come.
func TestSettleKey(t *testing.T) {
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
		rule limitRule
		k    keyFacts
		// batch is 10 when it is zero.
		batch int
		admit []string
		// starts are when they are due, from now: all now when it is nil.
		starts []time.Duration
		park   []string
		// wake and next are from now, and zero for none.
		wake, next time.Duration
	}{
		"nothing waits": {rule: limitRule{maxConcurrent: 2}},
		"a cap leaves what is not in use": {
			rule: limitRule{maxConcurrent: 3}, k: keyFacts{used: 1, jobs: []heldJob{job("a"), job("b"), job("c"), job("d")}},
			admit: []string{"a", "b"},
		},
		"a full key needs no look, and its due jobs wait for the limit": {
			rule: limitRule{maxConcurrent: 1}, k: keyFacts{used: 1, more: true, jobs: []heldJob{job("a", due)}},
			park: []string{"a"},
		},
		"more slots in use than a lowered cap has": {
			rule: limitRule{maxConcurrent: 2}, k: keyFacts{used: 5, jobs: []heldJob{job("a", due)}}, park: []string{"a"},
		},
		"the best go first, held or due": {
			rule: limitRule{maxConcurrent: 3}, k: keyFacts{jobs: []heldJob{
				job("late", since(-s)), job("c"), job("b", due), job("first", priority(1), due), job("last", priority(200), due),
			}}, admit: []string{"first", "b", "c"}, park: []string{"last"},
		},
		"a job on a paused queue waits, and needs no look": {
			rule: limitRule{maxConcurrent: 2}, k: keyFacts{jobs: []heldJob{job("p", due, paused, priority(1)), job("a")}},
			admit: []string{"a"}, park: []string{"p"},
		},
		"a job somebody has locked is looked for again": {
			rule: limitRule{maxConcurrent: 2}, k: keyFacts{more: true, jobs: []heldJob{job("a")}}, admit: []string{"a"}, wake: s,
		},
		"an old wake is cleared": {rule: limitRule{maxConcurrent: 2}, k: keyFacts{keyMarks: keyMarks{wake: in(-s)}}},
		"no rule lets all in, a batch at a time": {
			k: keyFacts{jobs: []heldJob{job("a", due), job("b", due), job("c", due)}}, batch: 2,
			admit: []string{"a", "b"}, park: []string{"c"}, wake: -1, // at once
		},
		"another pass has looked since": {
			k: keyFacts{woken: true, keyMarks: keyMarks{wake: in(s)}, jobs: []heldJob{job("a")}}, wake: s,
		},
		"another pass has looked and nothing waits": {k: keyFacts{woken: true, jobs: []heldJob{job("a")}}},
		"a rate paces the starts up to two seconds ahead": {
			rule:  limitRule{rate: 2, interval: s},
			k:     keyFacts{jobs: []heldJob{job("a", due), job("b", due), job("c", due), job("d", due), job("e", due), job("f", due), job("g", due)}},
			admit: []string{"a", "b", "c", "d", "e"}, starts: starts(0, 500*ms, s, 1500*ms, 2*s),
			park: []string{"f", "g"}, next: 2500 * ms, wake: 1500 * ms,
		},
		"a rate goes on from the key's next start": {
			rule: limitRule{rate: 1, interval: s}, k: keyFacts{keyMarks: keyMarks{next: in(700 * ms)}, jobs: []heldJob{job("a"), job("b"), job("c")}},
			admit: []string{"a", "b"}, starts: starts(700*ms, 1700*ms), next: 2700 * ms, wake: 1700 * ms,
		},
		"a rate whose next start is too far ahead": {
			rule: limitRule{rate: 1, interval: time.Minute}, k: keyFacts{keyMarks: keyMarks{next: in(30 * s)}, jobs: []heldJob{job("a", due)}},
			park: []string{"a"}, next: 30 * s, wake: 29 * s,
		},
		"a burst after a rest": {
			rule:  limitRule{rate: 1, interval: s, burst: 3},
			k:     keyFacts{keyMarks: keyMarks{next: in(-time.Hour)}, jobs: []heldJob{job("a"), job("b"), job("c"), job("d")}},
			admit: []string{"a", "b", "c", "d"}, starts: starts(0, 0, 0, s), next: 2 * s,
		},
		"what is left of a burst": {
			rule:  limitRule{rate: 1, interval: s, burst: 3},
			k:     keyFacts{keyMarks: keyMarks{next: in(-s)}, jobs: []heldJob{job("a"), job("b"), job("c")}},
			admit: []string{"a", "b", "c"}, starts: starts(0, 0, s), next: 2 * s,
		},
		"no more unclaimed than the burst and two seconds' worth": {
			rule:  limitRule{rate: 1, interval: s, burst: 1},
			k:     keyFacts{unclaimed: 2, jobs: []heldJob{job("a"), job("b")}},
			admit: []string{"a"}, next: s, wake: s,
		},
		"a job that expires before its start takes none": {
			rule:  limitRule{rate: 1, interval: s},
			k:     keyFacts{jobs: []heldJob{job("a"), job("b", expires(900*ms)), job("c", expires(1100*ms))}},
			admit: []string{"a", "c"}, starts: starts(0, s), next: 2 * s, wake: s,
		},
		"a job that has expired": {
			rule: limitRule{maxConcurrent: 1}, k: keyFacts{jobs: []heldJob{job("a", due, expires(0)), job("b")}},
			admit: []string{"b"}, park: []string{"a"},
		},
		"a cap and a rate, the cap first": {
			rule:  limitRule{maxConcurrent: 2, rate: 10, interval: s},
			k:     keyFacts{used: 1, jobs: []heldJob{job("a"), job("b")}},
			admit: []string{"a"}, next: 100 * ms,
		},
		"a rate without an interval is none": {
			rule:  limitRule{rate: 5},
			k:     keyFacts{jobs: []heldJob{job("a"), job("b")}},
			admit: []string{"a", "b"},
		},
		"a rate that has been taken away doesn't hold up the next look": {
			k: keyFacts{more: true, keyMarks: keyMarks{next: in(time.Hour)}}, next: 2 * s, wake: s,
		},
		"a next start that a slower rule left": {
			rule: limitRule{rate: 1, interval: s}, k: keyFacts{keyMarks: keyMarks{next: in(time.Hour)}, jobs: []heldJob{job("a")}},
			next: 3 * s, wake: 2 * s,
		},
		"the last start that the rate could have given out": {
			rule: limitRule{rate: 1, interval: s}, k: keyFacts{keyMarks: keyMarks{next: in(3 * s)}, jobs: []heldJob{job("a")}},
			next: 3 * s, wake: 2 * s,
		},
		"a burst that takes longer to rest than can be said": {
			rule:  limitRule{rate: 1, interval: 24 * time.Hour, burst: 200_000},
			k:     keyFacts{jobs: []heldJob{job("a"), job("b")}},
			admit: []string{"a", "b"}, next: 48*time.Hour - math.MaxInt64,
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
			d := settleKey(k, batch)
			var admit, park []string
			var at []time.Duration
			for _, j := range d.admit {
				admit, at = append(admit, j.id), append(at, j.start.Sub(decideNow))
			}
			for _, j := range d.park {
				park = append(park, j.id)
			}
			if c.starts == nil && len(at) > 0 {
				c.starts = make([]time.Duration, len(at))
			}
			assert.Equal(t, c.admit, admit)
			assert.Equal(t, c.starts, at)
			assert.Equal(t, c.park, park)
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

// TestSettleKeyMarksWhereSlotsBegin has usedFrom never pass a slot in use, and written for its
// own sake now and then alone.
func TestSettleKeyMarksWhereSlotsBegin(t *testing.T) {
	t.Parallel()
	k := keyFacts{rule: limitRule{maxConcurrent: 2}, used: 1, firstUsed: in(-time.Second), written: in(-time.Minute)}
	wrote := 0
	for i := range 80 {
		k.now = decideNow.Add(time.Duration(i) * time.Microsecond)
		if d := settleKey(k, 10); d.write {
			wrote++
			assert.True(t, d.usedFrom.Equal(k.firstUsed))
		}
	}
	assert.Equal(t, 10, wrote, "one occasion in eight")
	k.now, k.written = decideNow.Add(-time.Microsecond), in(-400*time.Millisecond)
	assert.False(t, settleKey(k, 10).write, "it has just been written")
	k.now, k.usedFrom = decideNow, in(0)
	d := settleKey(k, 10)
	assert.True(t, d.write, "it would hide a slot")
	assert.True(t, d.usedFrom.Equal(k.firstUsed))
	k.used, k.usedFrom = 0, in(time.Hour) // as after a clock that went back
	d = settleKey(k, 10)
	assert.True(t, d.write)
	assert.True(t, d.usedFrom.Equal(k.now))
	k.rule = limitRule{} // a cap may come later
	d = settleKey(k, 10)
	assert.True(t, d.write)
	assert.True(t, d.usedFrom.Equal(k.now))
}

// TestSettleKeyIdle has a row go only when a new one would allow no more.
func TestSettleKeyIdle(t *testing.T) {
	t.Parallel()
	rate := limitRule{rate: 1, interval: time.Second, burst: 10}
	for name, c := range map[string]struct {
		k    keyFacts
		want bool
	}{
		"nothing at all":             {keyFacts{rule: limitRule{maxConcurrent: 1}}, true},
		"a slot in use":              {keyFacts{rule: limitRule{maxConcurrent: 1}, used: 1}, false},
		"a job somebody has locked":  {keyFacts{rule: limitRule{maxConcurrent: 1}, more: true}, false},
		"a burst not yet rested":     {keyFacts{rule: rate, keyMarks: keyMarks{next: in(-8 * time.Second)}}, false},
		"a burst that is whole":      {keyFacts{rule: rate, keyMarks: keyMarks{next: in(-9 * time.Second)}}, true},
		"a next start still to come": {keyFacts{keyMarks: keyMarks{next: in(time.Second)}}, false},
	} {
		c.k.now = decideNow
		assert.Equal(t, c.want, settleKey(c.k, 10).idle, name)
	}
}

// naiveKey settles a key in the plainest way, to compare settleKey with: it looks for the best
// job again and again, and keeps the theoretical arrival time of a rate (the end of its burst) in
// the place of the next start. It returns the jobs that get in with their starts, and whether any
// other is left that isn't on a paused queue.
func naiveKey(k keyFacts, batch int) (admit []startingJob, left bool) {
	left = k.more
	per, burst := time.Duration(0), max(k.rule.burst, 1)
	if k.rule.rate > 0 {
		per = k.rule.interval / time.Duration(k.rule.rate)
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
		unclaimed := k.unclaimed + len(admit)
		switch {
		case k.rule.maxConcurrent > 0 && k.used+len(admit)+1 > k.rule.maxConcurrent,
			len(admit)+1 > batch,
			start.After(k.now.Add(2 * time.Second)),
			per > 0 && float64(unclaimed+1) > float64(burst)+2*float64(time.Second)*float64(k.rule.rate)/float64(k.rule.interval),
			best.expiresAt != nil && start.Compare(*best.expiresAt) >= 0:
			left = true
		default:
			admit = append(admit, startingJob{heldJob: *best, start: start})
			arrival = arrival.Add(per)
		}
	}
	return admit, left
}

// TestSettleKeyAgreesWithANaiveModel compares the two over random keys.
func TestSettleKeyAgreesWithANaiveModel(t *testing.T) {
	t.Parallel()
	pick := func(r *rand.Rand, v ...int) int { return v[r.IntN(len(v))] }
	for seed := range uint64(50_000) {
		r := rand.New(rand.NewPCG(seed, 7)) //nolint:gosec // a test's
		around := func(d time.Duration) time.Time {
			return in(time.Duration(r.Int64N(int64(2*d))) - d).Truncate(time.Microsecond)
		}
		k := keyFacts{
			now:  decideNow,
			rule: limitRule{maxConcurrent: pick(r, 0, 0, 1, 2, 5, 50), burst: pick(r, 0, 1, 2, 10)},
			used: pick(r, 0, 1, 2, 5, 60), unclaimed: pick(r, 0, 0, 1, 3, 20), more: r.IntN(4) == 0, woken: r.IntN(8) == 0,
		}
		if r.IntN(2) == 0 {
			k.rule.rate, k.rule.interval = pick(r, 1, 3, 10, 1000), time.Duration(pick(r, 1, 7, 60))*time.Second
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
		d := settleKey(k, batch)
		if k.woken && (k.wake.IsZero() || k.wake.After(k.now)) {
			require.Equal(t, keyDecision{keyMarks: k.keyMarks}, d, "seed %d", seed)
			continue
		}
		want, left := naiveKey(k, batch)
		require.Equal(t, want, d.admit, "seed %d: %+v", seed, k)

		// Every due job gets in or waits for the limit, and no other is written.
		for _, j := range k.jobs {
			in := slices.ContainsFunc(d.admit, func(a startingJob) bool { return a.id == j.id })
			parked := slices.ContainsFunc(d.park, func(p heldJob) bool { return p.id == j.id })
			require.Equal(t, j.due && !in, parked, "seed %d, job %s", seed, j.id)
		}
		// The key has a next look whenever one is needed, in time, and none otherwise.
		full := k.rule.maxConcurrent > 0 && k.used+len(d.admit) >= k.rule.maxConcurrent
		require.Equal(t, left && !full, !d.wake.IsZero(), "seed %d: %+v", seed, k)
		if !d.wake.IsZero() {
			require.False(t, d.wake.Before(k.now), "seed %d", seed)
			latest := in(time.Second)
			if k.rule.rate > 0 {
				latest = maxTime(latest, d.next.Add(-time.Second))
			}
			require.False(t, d.wake.After(latest), "seed %d", seed)
		}
	}
}

// TestSettleKeyLeavesNoJobBehind lives through the life of random keys: jobs come due, run for a
// while and end, and the key is settled when a job ends, when one comes due, and at its wake, and
// at no other time. No more than the cap run at once, the starts keep to the rate, and all jobs
// get to run.
func TestSettleKeyLeavesNoJobBehind(t *testing.T) {
	t.Parallel()
	for seed := range uint64(3000) {
		r := rand.New(rand.NewPCG(seed, 11)) //nolint:gosec // a test's
		rule := limitRule{maxConcurrent: r.IntN(4), burst: r.IntN(4)}
		if r.IntN(2) == 0 {
			rule.rate, rule.interval = 1+r.IntN(20), time.Second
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

			d := settleKey(k, batch)
			marks = d.keyMarks
			for _, j := range d.park {
				j.due = false
				waiting = append(waiting, life{heldJob: j})
			}
			for _, a := range d.admit {
				waiting = slices.DeleteFunc(waiting, func(j life) bool { return j.id == a.id })
				running = append(running, life{heldJob: a.heldJob, start: a.start, end: a.start.Add(time.Duration(1+r.IntN(900)) * time.Millisecond)})
				starts = append(starts, a.start)
			}
			if rule.maxConcurrent > 0 {
				require.LessOrEqual(t, len(running), rule.maxConcurrent, "seed %d", seed)
			}
		}
		require.Len(t, starts, jobs, "seed %d", seed)
		if per, _ := rule.pace(); per > 0 {
			for i := range starts { // in any stretch of time, the burst and what the rate allows
				for j := i; j < len(starts); j++ {
					allowed := max(rule.burst, 1) + int(starts[j].Sub(starts[i])/per)
					require.LessOrEqual(t, j-i+1, allowed, "seed %d", seed)
				}
			}
		}
	}
}
