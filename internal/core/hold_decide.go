package core

import (
	"cmp"
	"math"
	"slices"
	"time"
)

// What becomes of the jobs of one key is decided here and nowhere else, for both databases. The
// statements around settleKey read what it goes by and write what it says. Of a rule they know
// only how many jobs it could let in at most. It reads no clock and no database.

const (
	// startsAhead is how far ahead of now a rate gives out starts. The claim's own due check
	// paces them.
	startsAhead = 2 * time.Second
	// lookAgain is when a key that has room is looked at again while jobs of it wait. A key that
	// its rate has stopped is looked at as long before its next start.
	lookAgain = time.Second
	// markEvery is how long job_keys.used_from stays as it is at least, when nothing else of the
	// row changes.
	markEvery = 500 * time.Millisecond
)

// limitRule is the rule in force for a key. The zero rule has no cap and no rate.
type limitRule struct {
	maxConcurrent, rate, burst int
	interval                   time.Duration
}

// pace returns the time between two starts that the rate allows in the long run, and how long the
// key has to rest before a whole burst may start at once. Both are zero without a rate. A rest
// that is longer than a time.Duration can say is the longest that it can.
func (r limitRule) pace() (per, rest time.Duration) {
	if r.rate <= 0 {
		return 0, 0
	}
	per, more := r.interval/time.Duration(r.rate), time.Duration(max(r.burst, 1)-1)
	if per > 0 && more > math.MaxInt64/per {
		return per, math.MaxInt64
	}
	return per, more * per
}

// unclaimedCap is how many jobs of the key may be let in and not claimed yet, under a rate: its
// burst, and the starts of startsAhead. readKeysSQL counts up to the same number.
func (r limitRule) unclaimedCap() int {
	return max(r.burst, 1) + int(startsAhead.Milliseconds())*r.rate/max(int(r.interval.Milliseconds()), 1)
}

// most is the most jobs of the key that could be let in at once, at most batch, while used slots
// of it are in use. readKeysSQL has the same.
func (r limitRule) most(batch, used int) int {
	if r.maxConcurrent > 0 {
		batch = min(batch, max(r.maxConcurrent-used, 0))
	}
	if r.rate > 0 {
		batch = min(batch, r.unclaimedCap())
	}
	return batch
}

// keyMarks are the times that a key's row in job_keys holds, each zero for none.
type keyMarks struct {
	// next is when the key's next start may happen, by its rate.
	next time.Time
	// wake is when the gate is to look at the key again by itself.
	wake time.Time
	// usedFrom is a time before which no job that uses a slot of the key is due. It is zero on
	// SQLite, which counts the slots from the first.
	usedFrom time.Time
}

// keyFacts is what a key's jobs are decided by, read while the key is locked.
type keyFacts struct {
	keyMarks

	now  time.Time
	rule limitRule
	// written is when the key's row was last written.
	written time.Time
	// used is how many slots of the key are in use, counted up to its cap, or up to one without a
	// cap. firstUsed is when the first of their jobs was due.
	used      int
	firstUsed time.Time
	// unclaimed is how many of them no worker has claimed yet. It is counted under a rate alone.
	unclaimed int
	// jobs are the best jobs of each queue that are held for the limit, and the jobs whose hold
	// for their due time is up, in any order.
	jobs []heldJob
	// more is whether the key may have other jobs held for the limit on a queue that isn't
	// paused: there are more than it has room for, or somebody has locked one.
	more bool
	// woken is set when the key was asked for because of its wake alone.
	woken bool
}

// heldJob is a job that waits for its key.
type heldJob struct {
	id, queue   string
	priority    int
	scheduledAt time.Time
	// expiresAt is nil for a job that never expires.
	expiresAt *time.Time
	// due is set when its hold for its due time is up, and not when it was held for the limit
	// before.
	due bool
	// paused is whether its queue is.
	paused bool
	// at is where its row is on PostgreSQL, which nobody can move while it is locked.
	at string
}

// expiredBy reports whether the job has expired at t.
func (j *heldJob) expiredBy(t time.Time) bool { return j.expiresAt != nil && !j.expiresAt.After(t) }

// startingJob is a job that is let in, and when it is due.
type startingJob struct {
	heldJob

	start time.Time
}

// keyDecision is what becomes of a key and its jobs.
type keyDecision struct {
	// keyMarks are what the key's row is to hold, when write is set.
	keyMarks

	write bool
	// admit are the jobs to let in, and park the due ones that wait for the limit from now on.
	admit []startingJob
	park  []heldJob
	// idle is whether the key's row says nothing that a new one wouldn't: no slot is in use, no
	// look is due, and the next start is a whole burst in the past, so a new row gives no start
	// too many.
	idle bool
}

// settleKey decides which of a key's jobs get in, at most batch of them, and when the gate looks
// at the key again.
//
// The best go first, by priority, due time and id, whether they were held for the limit or have
// only now come due. Each takes a slot under the cap, and a start under the rate: the first at
// k.next, or as many before now as the burst still allows, and each later one a pace after the
// one before. A start is given out at most startsAhead before its time, and while fewer jobs than
// limitRule.unclaimedCap are unclaimed. A job that would have expired by its start takes none.
// One on a paused queue waits, and holds up no other.
//
// k.next can be later than the last start that the rate could have given out by now: under a rule
// that was slower, or by a clock that was ahead. Then it is that one, and not waited for.
//
// A key is never left without a next look. While all its slots are in use, the end of any is one.
// Otherwise it has a wake if a job is left that isn't on a paused queue.
func settleKey(k keyFacts, batch int) (d keyDecision) {
	d.keyMarks = k.keyMarks
	if k.woken && (k.wake.IsZero() || k.wake.After(k.now)) {
		return d // another pass has looked since
	}
	per, rest := k.rule.pace()
	if latest := k.now.Add(startsAhead + per); d.next.After(latest) {
		d.next = latest
	}
	start, slot := k.now, d.next
	if per > 0 {
		slot = maxTime(slot, k.now.Add(-rest))
	}
	full := func() bool { return k.rule.maxConcurrent > 0 && k.used+len(d.admit) >= k.rule.maxConcurrent }
	left := k.more
	for _, j := range inTurn(k.jobs) {
		paced := true
		if per > 0 {
			start = maxTime(k.now, slot)
			paced = start.Sub(k.now) <= startsAhead && k.unclaimed+len(d.admit) < k.rule.unclaimedCap()
		}
		if !j.paused && !full() && len(d.admit) < batch && paced && !j.expiredBy(start) {
			d.admit = append(d.admit, startingJob{heldJob: j, start: start})
			if per > 0 {
				slot = slot.Add(per)
				d.next = slot
			}
			continue
		}
		left = left || !j.paused
		if j.due {
			d.park = append(d.park, j)
		}
	}

	switch {
	case full() || !left:
		d.wake = time.Time{}
	case len(d.admit) >= batch:
		d.wake = k.now
	case per > 0:
		d.wake = maxTime(k.now, d.next.Add(-startsAhead)).Add(lookAgain)
	default:
		d.wake = k.now.Add(lookAgain)
	}
	d.idle = k.used+len(d.admit) == 0 && d.wake.IsZero() && !d.next.Add(rest).After(k.now)
	d.mark(k)
	return d
}

// mark moves usedFrom up to the first slot in use, or to now, which no job that is let in is due
// before, and decides whether the key's row is written.
//
// It is when a time has changed that somebody waits for, or when usedFrom would hide a slot. That
// usedFrom lags behind costs a count no more than to pass over the jobs that have gone since. So
// for its sake alone the row is written at most each markEvery, since each write leaves a version
// of it for the next lock to pass over, and then on one occasion in eight, by the clock: a busy
// key has hundreds of occasions a second, and one that is looked at now and then would be written
// each time for nothing.
func (d *keyDecision) mark(k keyFacts) {
	from := k.now
	if k.used > 0 && k.firstUsed.Before(from) {
		from = k.firstUsed
	}
	occasion := k.rule.maxConcurrent > 0 && k.now.Sub(k.written) >= markEvery && k.now.UnixMicro()%8 == 0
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
