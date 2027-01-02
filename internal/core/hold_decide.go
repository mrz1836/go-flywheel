package core

import (
	"cmp"
	"math"
	"slices"
	"time"
)

// What becomes of the jobs of one key is decided here and nowhere else. The statements around
// decideKey read what it goes by and write what it says. Of a rule they know only how many
// jobs it could let in at most.

const (
	// startsAhead is how far ahead of now a rate gives out starts. The claim's own due check
	// paces them.
	startsAhead = 2 * time.Second
	// lookAgain is when a key that has room is looked at again while jobs of it wait. A key that
	// its rate has stopped is looked at as long before its next start.
	lookAgain = time.Second
	// markEvery is how long a key's row isn't written for used_from alone (keyDecision.mark).
	markEvery = 500 * time.Millisecond
)

// pace returns the time between two starts that the rate allows in the long run, and how long
// the key has to rest before a whole burst may start at once. Both are zero without a rate.
func (r LimitRule) pace() (per, rest time.Duration) {
	if r.Rate <= 0 {
		return 0, 0
	}
	per, more := r.Interval/time.Duration(r.Rate), time.Duration(max(r.Burst, 1)-1)
	if per > 0 && more > math.MaxInt64/per {
		return per, math.MaxInt64 // a rule that plain SQL has stored
	}
	return per, more * per
}

// notLater is next, the next start of a key, or the last that the rate could have given out by
// now when that is earlier, as after a slower rule, or a clock that was ahead.
func (r LimitRule) notLater(next, now time.Time) time.Time {
	per, _ := r.pace()
	if latest := now.Add(startsAhead + per); next.After(latest) {
		return latest
	}
	return next
}

// unclaimedCap is how many jobs may be let in and not claimed yet, under a rate: its burst,
// and the starts of startsAhead. readKeysSQL has the same.
func (r LimitRule) unclaimedCap() int {
	return max(r.Burst, 1) + int(startsAhead.Milliseconds())*r.Rate/max(int(r.Interval.Milliseconds()), 1)
}

// most is how many jobs could be let in at once, at most batch, while used have a place, as
// readKeysSQL has it.
func (r LimitRule) most(batch, used int) int {
	if r.MaxConcurrent > 0 {
		batch = min(batch, max(r.MaxConcurrent-used, 0))
	}
	if r.Rate > 0 {
		batch = min(batch, r.unclaimedCap())
	}
	return batch
}

// keyMarks are the times that a key's row in job_keys holds, each zero for none.
type keyMarks struct {
	next time.Time // when the key's next start may happen, by its rate
	wake time.Time // when the gate is to look at the key again by itself
	// usedFrom is a time before which no job that has a place is due, where a count of the places
	// begins. It is zero on SQLite, which counts them from the first.
	usedFrom time.Time
}

// keyFacts is what a key's jobs are decided by, read while the key is locked.
type keyFacts struct {
	keyMarks

	now       time.Time
	rule      LimitRule
	written   time.Time // when the key's row was last written
	used      int       // how many jobs have a place, up to the cap, or up to one without a cap
	firstUsed time.Time // when the first of them was due
	unclaimed int       // how many of them nobody has claimed yet, under a rate alone
	// jobs are the best jobs of each queue that are held for the limit, and those that have come
	// due, in any order.
	jobs []heldJob
	// more is whether other jobs may be held for the limit, on a queue that isn't paused: there
	// are more than the key has room for, or somebody has locked one.
	more  bool
	woken bool // whether the key was asked for by its wake alone
}

// heldJob is a job that waits for a place.
type heldJob struct {
	id, queue   string
	priority    int
	scheduledAt time.Time
	expiresAt   *time.Time
	due         bool   // whether it was held for its due time until now, and not for the limit
	paused      bool   // whether its queue is
	at          string // its row's ctid on PostgreSQL
}

// expiredBy reports whether the job has expired at t.
func (j *heldJob) expiredBy(t time.Time) bool { return j.expiresAt != nil && !j.expiresAt.After(t) }

// startingJob is a job to let in, and when it is due then.
type startingJob struct {
	heldJob

	start time.Time
}

// keyDecision is what becomes of a key and its jobs.
type keyDecision struct {
	keyMarks // what the key's row is to hold, when write is set

	write bool
	in    []startingJob // the jobs to let in
	wait  []heldJob     // the due ones that are held for the limit from now on
	idle  bool          // whether the key's row says nothing that a new one wouldn't
}

// decideKey decides which of a key's jobs to let in, at most batch of them, and when the gate
// looks at the key again.
//
// The best get in first (inTurn), whether they were held for the limit or have only now come
// due. Under a rate the first starts at k.next, or as many before now as the burst still
// allows, and each later one a pace after the one before, at most startsAhead before its time.
// One that is on a paused queue, or would have expired by its start, holds up no other.
//
// A key is never left without a next look. While it is full, the end of any of its jobs is
// one. Otherwise it has a wake if a job is left that isn't on a paused queue.
func decideKey(k keyFacts, batch int) (d keyDecision) {
	d.keyMarks = k.keyMarks
	if k.woken && (k.wake.IsZero() || k.wake.After(k.now)) {
		return d // another pass has looked since
	}
	per, rest := k.rule.pace()
	d.next = k.rule.notLater(d.next, k.now)
	start, next := k.now, d.next
	if per > 0 {
		next = maxTime(next, k.now.Add(-rest))
	}
	full := func() bool { return k.rule.MaxConcurrent > 0 && k.used+len(d.in) >= k.rule.MaxConcurrent }
	left := k.more
	for _, j := range inTurn(k.jobs) {
		paced := true
		if per > 0 {
			start = maxTime(k.now, next)
			paced = start.Sub(k.now) <= startsAhead && k.unclaimed+len(d.in) < k.rule.unclaimedCap()
		}
		if !j.paused && !full() && len(d.in) < batch && paced && !j.expiredBy(start) {
			d.in = append(d.in, startingJob{heldJob: j, start: start})
			if per > 0 {
				next = next.Add(per)
				d.next = next
			}
			continue
		}
		left = left || !j.paused
		if j.due {
			d.wait = append(d.wait, j)
		}
	}

	switch {
	case full() || !left:
		d.wake = time.Time{}
	case len(d.in) >= batch:
		d.wake = k.now
	case per > 0:
		d.wake = maxTime(k.now, d.next.Add(-startsAhead)).Add(lookAgain)
	default:
		d.wake = k.now.Add(lookAgain)
	}
	// Once a whole burst has rested, a new row gives no start too many.
	d.idle = k.used+len(d.in) == 0 && d.wake.IsZero() && !d.next.Add(rest).After(k.now)
	d.mark(k)
	return d
}

// mark moves usedFrom up to the first place in use, or to now, which no job that is let in is
// due before, and decides whether the key's row is written. For usedFrom alone that is seldom,
// once each markEvery at most, and on one occasion in eight, by the clock: each write leaves a
// version for the next lock to pass over, and a count from too early only passes over the jobs
// that have gone since. A busy key has hundreds of occasions a second, and another needs none.
func (d *keyDecision) mark(k keyFacts) {
	from := k.now
	if k.used > 0 && k.firstUsed.Before(from) {
		from = k.firstUsed
	}
	occasion := k.rule.MaxConcurrent > 0 && k.now.Sub(k.written) >= markEvery && k.now.UnixMicro()%8 == 0
	d.write = !d.next.Equal(k.next) || !d.wake.Equal(k.wake) || from.Before(k.usedFrom) ||
		occasion && !from.Equal(k.usedFrom)
	if d.write {
		d.usedFrom = from
	}
}

// inTurn returns jobs in the order that they get in.
func inTurn(jobs []heldJob) []heldJob {
	return slices.SortedFunc(slices.Values(jobs), func(a, b heldJob) int {
		return cmp.Or(cmp.Compare(a.priority, b.priority), a.scheduledAt.Compare(b.scheduledAt), cmp.Compare(a.id, b.id))
	})
}
