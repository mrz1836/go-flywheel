//go:build loadtest

package loadtest

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// The soak's job behaviors: what the worker does with a job, carried in its args
// and recorded on every attempt.
const (
	// behaviorFast works 50–250 ms and succeeds.
	behaviorFast = "fast"
	// behaviorSlow works 1.2–1.7 leases, so only lease renewal keeps it claimed.
	behaviorSlow = "slow"
	// behaviorFlaky fails its first attempt and succeeds on the retry.
	behaviorFlaky = "flaky"
	// behaviorDoomed fails every attempt and ends discarded after three.
	behaviorDoomed = "doomed"
	// behaviorSnoozeOnce snoozes its first attempt and succeeds after.
	behaviorSnoozeOnce = "snooze-once"
	// behaviorEffect calls the fake external system with its effect key, and
	// fails its first attempt after the call, so the retry calls again.
	behaviorEffect = "effect"
	// behaviorFanOut enqueues three children when it succeeds.
	behaviorFanOut = "fan-out"
	// behaviorGroup enqueues three children and a continuation that runs once
	// all three have finished.
	behaviorGroup = "group"
	// behaviorChild is a fan-out or group child, and behaviorContinuation a
	// group's continuation; both work like behaviorFast.
	behaviorChild        = "child"
	behaviorContinuation = "continuation"
	// behaviorPeriodic is a periodic fire; it works like behaviorFast.
	behaviorPeriodic = "periodic"
)

// continuationIndex is the child index a continuation records, beside the
// children's 0, 1 and 2; a job with no parent records noChildIndex.
const (
	continuationIndex = -1
	noChildIndex      = -2
	soakChildren      = 3
)

// soakAttempt is one row of the attempt ledger: one worker's run of one job.
type soakAttempt struct {
	RunID       string
	JobID       string
	Incarnation string
	Behavior    string
	Parent      string
	ChildIndex  int
	// LimitKey is the job's key under the soak's limit, empty for none.
	LimitKey  string
	StartedAt time.Time
	// EndedAt is zero while the attempt is open: its worker has not returned, or
	// its process died before it could.
	EndedAt time.Time
}

// timeSpan is a closed interval; a zero to is open-ended.
type timeSpan struct{ from, to time.Time }

// contains reports whether t falls in the span.
func (s timeSpan) contains(t time.Time) bool {
	return !t.Before(s.from) && (s.to.IsZero() || !t.After(s.to))
}

// attemptEnd returns when an attempt stopped running, at the latest: its
// recorded end, or else the death of its process. open is true while neither is
// known, which means the attempt may still be running.
func attemptEnd(a soakAttempt, deaths map[string]time.Time) (end time.Time, open bool) {
	if !a.EndedAt.IsZero() {
		return a.EndedAt, false
	}
	if d, ok := deaths[a.Incarnation]; ok {
		return d, false
	}
	return time.Time{}, true
}

// scanOverlaps finds the attempts of one job that ran at the same time.
//
// attempts are one job's, in any order; deaths maps each dead process
// incarnation to when the supervisor reaped it. An attempt left open by a dead
// process ran until that death at the latest. One left open by a live process
// may still be running, so an attempt that started after it is pending, never a
// violation: the final pass, after every process has stopped, decides it.
//
// Every interval is compared against the furthest-reaching earlier one, which
// finds every overlapping pair's later member without comparing all pairs.
func scanOverlaps(attempts []soakAttempt, deaths map[string]time.Time) (found []SoakOverlap, pending int) {
	sorted := slices.Clone(attempts)
	slices.SortFunc(sorted, func(a, b soakAttempt) int { return a.StartedAt.Compare(b.StartedAt) })

	var cover *soakAttempt
	var coverEnd time.Time
	coverOpen := false
	for i := range sorted {
		b := &sorted[i]
		bEnd, bOpen := attemptEnd(*b, deaths)
		if cover != nil {
			switch {
			case coverOpen:
				pending++
			case b.StartedAt.Before(coverEnd):
				end := coverEnd
				if !bOpen && bEnd.Before(end) {
					end = bEnd
				}
				found = append(found, SoakOverlap{
					JobID:             b.JobID,
					FirstRun:          cover.RunID,
					FirstIncarnation:  cover.Incarnation,
					SecondRun:         b.RunID,
					SecondIncarnation: b.Incarnation,
					SecondStartedAt:   b.StartedAt,
					OverlapSeconds:    end.Sub(b.StartedAt).Seconds(),
					Class:             overlapViolation,
				})
			}
		}
		if cover == nil || bOpen || (!coverOpen && bEnd.After(coverEnd)) {
			cover, coverEnd, coverOpen = b, bEnd, bOpen
		}
	}
	return found, pending
}

// startsOverCap counts the attempts of one key, in the order they started, that
// started while limit others of the key still ran. An attempt left open by a killed
// process ran until that process's death at the latest. Those of a job in cancelled
// don't count: a cancel gives the job's place away at once, while its worker may
// still run.
func startsOverCap(attempts []soakAttempt, limit int, deaths map[string]time.Time, cancelled map[string]bool) int {
	over := 0
	var running []time.Time // when each ends
	for _, a := range attempts {
		if cancelled[a.JobID] {
			continue
		}
		end, open := attemptEnd(a, deaths)
		if open {
			end = a.StartedAt.Add(math.MaxInt64)
		}
		running = slices.DeleteFunc(running, func(t time.Time) bool { return !t.After(a.StartedAt) })
		if running = append(running, end); len(running) > limit {
			over++
		}
	}
	return over
}

// limitCheck judges what startsOverCap counted over attempts of limited jobs.
func limitCheck(keys, limit int, over, attempts int64, err error) SoakCheck {
	c := SoakCheck{Name: checkLimitHeld, Verdict: VerdictPass, Checked: attempts, Violations: over}
	switch {
	case over > 0:
		c.Verdict = VerdictFail
		c.Detail = fmt.Sprintf("%d attempts started while %d others of their key ran", over, limit)
	case err != nil:
		c.Verdict = VerdictInconclusive
		c.Detail = "the ledger could not be read: " + err.Error()
	case attempts == 0:
		c.Verdict = VerdictInconclusive
		c.Detail = "no job under the limit ran"
	default:
		c.Detail = fmt.Sprintf("never more than %d of a key at once, across %d attempts of %d keys", limit, attempts, keys)
	}
	return c
}

// deadlockCheck judges PostgreSQL's count of the deadlocks it broke in the
// database, before the run and after it: everybody's, so the run needs a database
// to itself. A server that crashed has lost the count.
func deadlockCheck(before, after int64, err error) SoakCheck {
	c := SoakCheck{Name: checkNoDeadlock, Verdict: VerdictPass, Violations: max(after-before, 0)}
	switch {
	case err != nil:
		c.Verdict = VerdictInconclusive
		c.Detail = "the server's count could not be read: " + err.Error()
	case after < before:
		c.Verdict = VerdictInconclusive
		c.Detail = "the server lost its count during the run"
	case after > before:
		c.Verdict = VerdictFail
		c.Detail = fmt.Sprintf("PostgreSQL broke %d deadlocks in the database, the run's or those of whatever else used it", after-before)
	default:
		c.Detail = "PostgreSQL broke no deadlock in the database"
	}
	return c
}

// clockStepNearby is how close to an overlap a clock step must be to explain it.
const clockStepNearby = time.Minute

// classifyOverlaps labels each overlap. One whose later attempt started inside a
// window the runtime does not promise to ride out (outside, the spans of the
// windows outside the envelope) is outside-envelope; one no longer than a step of
// the host's clock near it is ambiguous, since the step may have made it; the
// rest stay violations.
func classifyOverlaps(found []SoakOverlap, outside []timeSpan, steps []SoakClockStep) []SoakOverlap {
	out := slices.Clone(found)
	for i := range out {
		o := &out[i]
		for _, span := range outside {
			if span.contains(o.SecondStartedAt) {
				o.Class = overlapOutsideEnvelope
				break
			}
		}
		if o.Class != overlapViolation {
			continue
		}
		for _, st := range steps {
			near := st.At.Sub(o.SecondStartedAt)
			if near < 0 {
				near = -near
			}
			if near <= clockStepNearby && math.Abs(st.StepSeconds) >= o.OverlapSeconds {
				o.Class = overlapAmbiguous
				break
			}
		}
	}
	return out
}

// trackedJob is a job the checker is following until it sees it terminal.
type trackedJob struct {
	behavior string
	seen     time.Time
}

// jobTracker follows every job the soak knows of.
type jobTracker struct {
	retention time.Duration
	live      map[string]*trackedJob
	retired   map[string]time.Time

	lost         []string
	unverifiable []string
	stuck        []string

	succeeded, discarded, cancelled, expired int64
	succeededEffects                         []string
	succeededParents                         map[string]string
}

// newJobTracker returns an empty tracker for a run with the given retention.
func newJobTracker(retention time.Duration) *jobTracker {
	return &jobTracker{
		retention:        retention,
		live:             map[string]*trackedJob{},
		retired:          map[string]time.Time{},
		succeededParents: map[string]string{},
	}
}

// lostSlack absorbs the difference between the clock that stamps finalized_at
// and the one that decides retention's cutoff. Both are this host's, so a few
// seconds is generous.
const lostSlack = 5 * time.Second

// track starts following a job, known to be unfinished at at: its enqueue, or
// the start of an attempt. It refuses a job it already follows or saw finish,
// so an old attempt row cannot bring a finished job back. It reports whether it
// took the job.
func (t *jobTracker) track(id, behavior string, at time.Time) bool {
	if _, ok := t.live[id]; ok {
		return false
	}
	if _, ok := t.retired[id]; ok {
		return false
	}
	t.live[id] = &trackedJob{behavior: behavior, seen: at}
	return true
}

// terminalState reports whether a jobs.state is final.
func terminalState(state string) bool {
	return slices.Contains(flywheel.TerminalStates(), flywheel.JobState(state))
}

// observe records what one query of the jobs table saw: states holds the jobs it
// found among ids, by id. queryStart is when the query began (the job was in that
// state at some instant after it), and queryEnd when it returned (a job missing
// from it was gone by then).
//
// A job seen unfinished stays followed. A job seen finished is retired. A job
// gone is judged: retention deletes a job no sooner than its retention window
// after it finished, and it was last seen unfinished at seen, so gone before
// seen + retention is lost; gone later, it may have finished between two checks
// and been deleted, and the soak cannot tell, so it is unverifiable. With final
// set, after the drain, a job still present and unfinished is stuck.
func (t *jobTracker) observe(ids []string, states map[string]string, queryStart, queryEnd time.Time, final bool) {
	for _, id := range ids {
		j, ok := t.live[id]
		if !ok {
			continue
		}
		state, present := states[id]
		switch {
		case present && terminalState(state):
			delete(t.live, id)
			t.retired[id] = queryEnd
			t.retire(id, j.behavior, state)
		case present && final:
			delete(t.live, id)
			t.stuck = append(t.stuck, id)
		case present:
			j.seen = queryStart
		default:
			delete(t.live, id)
			if queryEnd.Before(j.seen.Add(t.retention - lostSlack)) {
				t.lost = append(t.lost, id)
			} else {
				t.unverifiable = append(t.unverifiable, id)
			}
		}
	}
}

// retire counts a job seen in a terminal state, and keeps what the final checks
// need: the succeeded effect jobs, whose keys must have reached the external
// system, and the succeeded parents, whose children must all exist.
func (t *jobTracker) retire(id, behavior, state string) {
	switch state {
	case "succeeded":
		t.succeeded++
		switch behavior {
		case behaviorEffect:
			t.succeededEffects = append(t.succeededEffects, id)
		case behaviorFanOut, behaviorGroup:
			t.succeededParents[id] = behavior
		}
	case "discarded":
		t.discarded++
	case "cancelled":
		t.cancelled++
	case "expired":
		t.expired++
	}
}

// pruneRetired forgets the jobs retired before cutoff. A retired job is kept
// only while its attempt rows can still turn up in the checker's window, so the
// tracker's memory follows the window, not the run.
func (t *jobTracker) pruneRetired(cutoff time.Time) {
	for id, at := range t.retired {
		if at.Before(cutoff) {
			delete(t.retired, id)
		}
	}
}

// liveIDs returns the ids still followed, sorted.
func (t *jobTracker) liveIDs() []string {
	ids := make([]string, 0, len(t.live))
	for id := range t.live {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// lostCheck judges the tracker after the final pass.
func (t *jobTracker) lostCheck(tracked int64) SoakCheck {
	c := SoakCheck{Name: checkNoLost, Verdict: VerdictPass, Checked: tracked}
	c.Violations = int64(len(t.lost) + len(t.stuck))
	switch {
	case c.Violations > 0:
		c.Verdict = VerdictFail
		c.Detail = fmt.Sprintf("%d lost (gone sooner than retention could remove them: %s), %d stuck "+
			"unfinished after the drain (%s)", len(t.lost), examples(t.lost), len(t.stuck), examples(t.stuck))
	case len(t.unverifiable) > 0:
		c.Verdict = VerdictInconclusive
		c.Detail = fmt.Sprintf("%d jobs disappeared after retention could have removed them, without the "+
			"checker seeing them finish (%s): check more often than retention runs", len(t.unverifiable),
			examples(t.unverifiable))
	default:
		c.Detail = fmt.Sprintf("every one of %d jobs was seen finished or is finished", tracked)
	}
	return c
}

// examples renders up to five ids.
func examples(ids []string) string {
	if len(ids) == 0 {
		return "none"
	}
	if len(ids) > 5 {
		return strings.Join(ids[:5], ", ") + fmt.Sprintf(" and %d more", len(ids)-5)
	}
	return strings.Join(ids, ", ")
}

// effectRecord is what the fake external system saw from one job.
type effectRecord struct {
	key   string
	extra []string
	calls int64
}

// judgeEffects judges the fake external system's records: each job sent at most
// one distinct key, that key is the job's effect key (its id, a colon, and
// "effect"), and every effect job seen succeeded sent one. byJob is keyed by job
// id; succeeded lists the effect jobs seen succeeded.
//
// With the key built from the job id, a second key means a worker computed it
// from something that changes per attempt. That is the mistake the check exists
// to catch, and the one Job.EffectKey removes.
func judgeEffects(byJob map[string]*effectRecord, succeeded []string) SoakCheck {
	c := SoakCheck{Name: checkEffectsOnce, Verdict: VerdictPass, Checked: int64(len(byJob))}
	var bad []string
	jobs := make([]string, 0, len(byJob))
	for id := range byJob {
		jobs = append(jobs, id)
	}
	slices.Sort(jobs)
	for _, id := range jobs {
		r := byJob[id]
		switch {
		case len(r.extra) > 0:
			bad = append(bad, fmt.Sprintf("%s sent %d keys", id, 1+len(r.extra)))
		case r.key != id+":effect":
			bad = append(bad, fmt.Sprintf("%s sent the key %q", id, r.key))
		}
	}
	for _, id := range succeeded {
		if _, ok := byJob[id]; !ok {
			bad = append(bad, id+" succeeded without calling")
		}
	}
	c.Violations = int64(len(bad))
	if c.Violations > 0 {
		c.Verdict = VerdictFail
		c.Detail = examples(bad)
		return c
	}
	c.Detail = fmt.Sprintf("%d jobs each sent one key, their own; all %d seen succeeded had called",
		len(byJob), len(succeeded))
	return c
}

// txMode is how a transactional enqueue ended, as the producer saw it.
type txMode int

// The ways a transactional enqueue can end.
const (
	txCommitted txMode = iota
	txRolledBack
	txFailed
	txAmbiguous
)

// txResolution is a transactional enqueue's outcome and what a read found.
type txResolution struct {
	mode   txMode
	domain bool
	job    bool
}

// judgeTx reports whether the domain row and the job agree with how the
// transaction ended, and whether the job landed (so the soak follows it). A
// commit leaves both; a rollback, or a failure before COMMIT, neither; a COMMIT
// that returned an error may have landed either way, but never half.
func judgeTx(r txResolution) (consistent, landed bool) {
	switch r.mode {
	case txCommitted:
		return r.domain && r.job, r.domain && r.job
	case txRolledBack, txFailed:
		return !r.domain && !r.job, false
	case txAmbiguous:
		return r.domain == r.job, r.domain && r.job
	}
	return false, false
}

// faultsRecoveredCheck judges the fault windows: each must have recovered by its
// deadline with its outage inside the envelope, and each failover command must
// have succeeded. A run that injected nothing cannot say whether recovery works.
func faultsRecoveredCheck(windows []SoakWindow) SoakCheck {
	c := SoakCheck{Name: checkFaultsRecovered, Verdict: VerdictPass, Checked: int64(len(windows))}
	if len(windows) == 0 {
		c.Verdict = VerdictInconclusive
		c.Detail = "no fault was injected, so recovery was not exercised"
		return c
	}
	var reasons []string
	for i, w := range windows {
		var why []string
		if !w.Recovered {
			why = append(why, "did not recover")
		}
		if !w.InsideEnvelope {
			why = append(why, fmt.Sprintf("its %s outage was outside the envelope", seconds(w.OutageSeconds)))
		}
		if f := w.Failover; f != nil && (f.ExitStatus != 0 || f.TimedOut || f.Error != "") {
			why = append(why, fmt.Sprintf("its command failed (exit %d)", f.ExitStatus))
		}
		if len(why) > 0 {
			c.Violations++
			reasons = append(reasons, fmt.Sprintf("#%d %s %s", i+1, w.Kind, strings.Join(why, " and ")))
		}
	}
	if c.Violations > 0 {
		c.Verdict = VerdictFail
		c.Detail = strings.Join(reasons, "; ")
		return c
	}
	c.Detail = fmt.Sprintf("%d windows, each recovered inside the envelope", len(windows))
	return c
}

// slotCount is how many distinct jobs ran as one child slot of one parent.
type slotCount struct {
	jobs  int64
	jobID string
}

// judgeFollowUps judges the follow-ups of the parents seen to succeed (parents,
// id to behavior): each has exactly one job per child slot, and a group parent
// exactly one continuation, which finished (it is not in stuck). children maps a
// parent to its slots, child index to how many distinct jobs ran in it; a slot
// that ran as two jobs is a violation whether or not its parent was seen.
func judgeFollowUps(parents map[string]string, children map[string]map[int]slotCount, stuck map[string]bool) SoakCheck {
	c := SoakCheck{Name: checkFollowUps, Verdict: VerdictPass, Checked: int64(len(parents))}
	var bad []string
	ids := make([]string, 0, len(parents))
	for id := range parents {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, parent := range ids {
		slots := children[parent]
		var why []string
		for i := range soakChildren {
			if n := slots[i].jobs; n != 1 {
				why = append(why, fmt.Sprintf("child %d ran as %d jobs", i, n))
			}
		}
		k := slots[continuationIndex]
		switch {
		case parents[parent] != behaviorGroup:
			if k.jobs != 0 {
				why = append(why, "a fan-out parent got a continuation")
			}
		case k.jobs != 1:
			why = append(why, fmt.Sprintf("the continuation ran as %d jobs", k.jobs))
		case stuck[k.jobID]:
			why = append(why, "the continuation never finished")
		}
		if len(why) > 0 {
			bad = append(bad, parent+": "+strings.Join(why, ", "))
		}
	}
	for parent, slots := range children {
		if _, seen := parents[parent]; seen {
			continue
		}
		for i, n := range slots {
			if n.jobs > 1 {
				bad = append(bad, fmt.Sprintf("%s: slot %d ran as %d jobs", parent, i, n.jobs))
			}
		}
	}
	c.Violations = int64(len(bad))
	if c.Violations > 0 {
		c.Verdict = VerdictFail
		c.Detail = examples(bad)
		return c
	}
	c.Detail = fmt.Sprintf("each of %d parents seen succeeded has its %d children, and each group parent one "+
		"finished continuation", len(parents), soakChildren)
	return c
}

// overlapCheck judges the overlaps the final pass found among attempts ledger
// rows. Only a violation fails it. An overlap outside the envelope is listed,
// and its window fails faults-recovered instead; an ambiguous one, or an attempt
// still open in a live process, leaves it undecided.
func overlapCheck(overlaps []SoakOverlap, attempts int64, pending int, err error) SoakCheck {
	c := SoakCheck{Name: checkNoOverlap, Verdict: VerdictPass, Checked: attempts}
	if err != nil {
		c.Verdict = VerdictInconclusive
		c.Detail = "the ledger could not be read: " + err.Error()
		return c
	}
	classes := map[string]int{}
	for _, o := range overlaps {
		classes[o.Class]++
	}
	c.Violations = int64(classes[overlapViolation])
	switch {
	case c.Violations > 0:
		c.Verdict = VerdictFail
		c.Detail = fmt.Sprintf("%d pairs of attempts of one job ran at once", c.Violations)
	case pending > 0:
		c.Verdict = VerdictInconclusive
		c.Detail = fmt.Sprintf("%d attempts were still open in a running process", pending)
	case classes[overlapAmbiguous] > 0:
		c.Verdict = VerdictInconclusive
		c.Detail = fmt.Sprintf("%d overlaps were no longer than a step of the host's clock near them",
			classes[overlapAmbiguous])
	default:
		c.Detail = fmt.Sprintf("no two attempts of one job overlapped across %d attempts", attempts)
	}
	if n := classes[overlapOutsideEnvelope]; n > 0 {
		c.Detail += fmt.Sprintf("; %d overlaps began inside a window outside the envelope and are listed apart", n)
	}
	return c
}

// unexpectedExitsCheck judges the processes' exits: each must be a fault's
// SIGKILL or a clean stop after the final SIGTERM.
func unexpectedExitsCheck(incs []SoakIncarnation) SoakCheck {
	c := SoakCheck{Name: checkUnexpectedExits, Verdict: VerdictPass, Checked: int64(len(incs))}
	var bad []string
	for _, inc := range incs {
		if !inc.Expected {
			bad = append(bad, inc.ID+" "+inc.Exit)
		}
	}
	c.Violations = int64(len(bad))
	if c.Violations > 0 {
		c.Verdict = VerdictFail
		c.Detail = examples(bad)
		return c
	}
	c.Detail = fmt.Sprintf("each of %d process incarnations ended by a fault's SIGKILL or the final SIGTERM",
		len(incs))
	return c
}
