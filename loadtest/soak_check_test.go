//go:build loadtest

package loadtest

import (
	"slices"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
)

// soakT0 is an arbitrary instant the checker tests count from.
//
//nolint:gochecknoglobals // a fixed reference instant for table-driven tests
var soakT0 = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// at returns soakT0 plus s seconds.
func at(s float64) time.Time { return soakT0.Add(time.Duration(s * float64(time.Second))) }

// attempt builds one ledger row; a negative end leaves it open.
func attempt(run, inc string, start, end float64) soakAttempt {
	a := soakAttempt{RunID: run, JobID: "job", Incarnation: inc, StartedAt: at(start)}
	if end >= 0 {
		a.EndedAt = at(end)
	}
	return a
}

// TestSoakDetectsOverlappingAttempts proves the overlap scan: two attempts of one
// job that ran at once are found, adjacent ones are not, an open interval in a
// process that died lasts until its death, and one in a live process is pending,
// never a violation. Then the classes: an overlap that began inside a window
// outside the envelope, or one no longer than a nearby clock step, is labelled
// rather than counted.
func TestSoakDetectsOverlappingAttempts(t *testing.T) {
	t.Parallel()

	deaths := map[string]time.Time{"worker-1.1": at(12)}

	cases := []struct {
		name        string
		attempts    []soakAttempt
		wantFound   int
		wantPending int
		wantSeconds float64
	}{
		{
			name:        "overlapping",
			attempts:    []soakAttempt{attempt("a", "worker-1.1", 0, 10), attempt("b", "worker-2.1", 8, 15)},
			wantFound:   1,
			wantSeconds: 2,
		},
		{
			name:     "adjacent",
			attempts: []soakAttempt{attempt("a", "worker-2.1", 0, 10), attempt("b", "worker-2.1", 10, 15)},
		},
		{
			name:     "out of order but disjoint",
			attempts: []soakAttempt{attempt("b", "worker-2.1", 11, 15), attempt("a", "worker-2.1", 0, 10)},
		},
		{
			// worker-1.1 died at 12 s with the attempt open, so the attempt ran until
			// then at the latest: a later attempt from 20 s is clean...
			name:     "open in a dead process, then a later attempt",
			attempts: []soakAttempt{attempt("a", "worker-1.1", 0, -1), attempt("b", "worker-2.1", 20, 25)},
		},
		{
			// ...and one from 11 s overlaps it by a second.
			name:        "open in a dead process, overlapped",
			attempts:    []soakAttempt{attempt("a", "worker-1.1", 0, -1), attempt("b", "worker-2.1", 11, 25)},
			wantFound:   1,
			wantSeconds: 1,
		},
		{
			// worker-2.1 is alive, so its open attempt may still be running: the
			// later attempt is pending, not yet a violation.
			name:        "open in a live process",
			attempts:    []soakAttempt{attempt("a", "worker-2.1", 0, -1), attempt("b", "worker-3.1", 20, 25)},
			wantPending: 1,
		},
		{
			name: "one long attempt covering two",
			attempts: []soakAttempt{
				attempt("a", "worker-2.1", 0, 30), attempt("b", "worker-3.1", 5, 10), attempt("c", "worker-3.1", 12, 14),
			},
			wantFound: 2,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			found, pending := scanOverlaps(tc.attempts, deaths)
			if len(found) != tc.wantFound {
				t.Fatalf("found %d overlaps (%+v), want %d", len(found), found, tc.wantFound)
			}
			if pending != tc.wantPending {
				t.Errorf("pending = %d, want %d", pending, tc.wantPending)
			}
			for _, o := range found {
				if o.Class != overlapViolation {
					t.Errorf("an unclassified overlap is a violation, got %q", o.Class)
				}
				if o.JobID != "job" {
					t.Errorf("JobID = %q, want job", o.JobID)
				}
			}
			if tc.wantSeconds > 0 && found[0].OverlapSeconds != tc.wantSeconds {
				t.Errorf("OverlapSeconds = %v, want %v", found[0].OverlapSeconds, tc.wantSeconds)
			}
		})
	}

	t.Run("classes", func(t *testing.T) {
		t.Parallel()
		found := []SoakOverlap{
			{JobID: "inside", SecondStartedAt: at(100), OverlapSeconds: 3, Class: overlapViolation},
			{JobID: "stepped", SecondStartedAt: at(300), OverlapSeconds: 0.4, Class: overlapViolation},
			{JobID: "real", SecondStartedAt: at(500), OverlapSeconds: 2, Class: overlapViolation},
		}
		outside := []timeSpan{{from: at(90), to: at(120)}}
		steps := []SoakClockStep{{At: at(305), StepSeconds: -0.5}}
		got := classifyOverlaps(found, outside, steps)
		want := map[string]string{
			"inside":  overlapOutsideEnvelope,
			"stepped": overlapAmbiguous,
			"real":    overlapViolation,
		}
		for _, o := range got {
			if o.Class != want[o.JobID] {
				t.Errorf("%s: Class = %q, want %q", o.JobID, o.Class, want[o.JobID])
			}
		}
	})
}

// TestSoakDetectsJobsOverTheirLimit proves the limit's check: a third attempt of a
// key beside two others is found under a cap of two, and not once one has ended, its
// process has died, or its job was cancelled. Then the verdicts of it and of the
// deadlocks.
func TestSoakDetectsJobsOverTheirLimit(t *testing.T) {
	t.Parallel()

	deaths := map[string]time.Time{"worker-1.1": at(4)}
	job := func(id, inc string, start, end float64) soakAttempt {
		a := attempt(id, inc, start, end)
		a.JobID = id
		return a
	}
	a, b := job("a", "worker-2.1", 0, 10), job("b", "worker-1.1", 1, -1)
	for _, tc := range []struct {
		name  string
		third soakAttempt
		want  int
	}{
		{"beside both", job("c", "worker-2.1", 3, 5), 1},
		{"after the process of one has died", job("c", "worker-2.1", 4, 5), 0},
		{"after one has ended", job("c", "worker-2.1", 10, 12), 0},
		{"of a job that was cancelled", job("gone", "worker-2.1", 3, 5), 0},
	} {
		if got := startsOverCap([]soakAttempt{a, b, tc.third}, 2, deaths, map[string]bool{"gone": true}); got != tc.want {
			t.Errorf("a third attempt %s: %d over the cap, want %d", tc.name, got, tc.want)
		}
	}
	alive := job("b", "worker-2.1", 1, -1)
	if got := startsOverCap([]soakAttempt{a, alive, job("c", "worker-2.1", 9, 12)}, 2, deaths, nil); got != 1 {
		t.Errorf("an attempt that is still open counts for as long as its process lives: %d over the cap, want 1", got)
	}

	for _, tc := range []struct {
		got  SoakCheck
		want string
	}{
		{limitCheck(10, 2, 0, 50, nil), VerdictPass},
		{limitCheck(10, 2, 1, 50, nil), VerdictFail},
		{limitCheck(10, 2, 0, 0, nil), VerdictInconclusive},
		{limitCheck(10, 2, 0, 50, errCannotBegin), VerdictInconclusive},
		{deadlockCheck(3, 3, nil), VerdictPass},
		{deadlockCheck(3, 4, nil), VerdictFail},
		{deadlockCheck(3, 0, nil), VerdictInconclusive},
		{deadlockCheck(3, 3, errCannotBegin), VerdictInconclusive},
	} {
		if tc.got.Verdict != tc.want {
			t.Errorf("%+v, want %s", tc.got, tc.want)
		}
	}
}

// TestEveryFinishedStateIsHandled proves the tracker retires and counts a job that ended
// in any of the runtime's finished states, and goes on following one in any other.
func TestEveryFinishedStateIsHandled(t *testing.T) {
	t.Parallel()
	see := func(state flywheel.JobState) *jobTracker {
		tr := newJobTracker(time.Minute)
		tr.track("job", behaviorFast, at(0))
		tr.observe([]string{"job"}, map[string]string{"job": string(state)}, at(1), at(1), false)
		return tr
	}
	for _, state := range flywheel.TerminalStates() {
		tr := see(state)
		if _, retired := tr.retired["job"]; !retired || len(tr.live) != 0 {
			t.Errorf("a %s job is still followed", state)
		}
		if n := tr.succeeded + tr.discarded + tr.cancelled + tr.expired; n != 1 {
			t.Errorf("a %s job is counted %d times, want once", state, n)
		}
	}
	for _, state := range flywheel.NonTerminalStates() {
		if tr := see(state); len(tr.live) != 1 {
			t.Errorf("a %s job is no longer followed", state)
		}
	}
}

// TestSoakDetectsLostJob proves the tracker tells a lost job from one retention
// removed: absent sooner than retention could have removed it is lost; absent
// later, never seen finished, cannot be judged; seen finished and then absent is
// simply retired. After the drain, a job still present and not finished is stuck.
func TestSoakDetectsLostJob(t *testing.T) {
	t.Parallel()

	const retention = time.Minute
	tr := newJobTracker(retention)
	for _, id := range []string{"lost", "late", "retired", "running", "stuck"} {
		if !tr.track(id, "fast", at(0)) {
			t.Fatalf("track(%q) refused a new job", id)
		}
	}
	if tr.track("lost", "fast", at(1)) {
		t.Error("track accepted a job it already follows")
	}

	// t=10s: every job is seen alive except "retired", which has finished.
	all := []string{"lost", "late", "retired", "running", "stuck"}
	tr.observe(all, map[string]string{
		"lost": "running", "late": "available", "retired": "succeeded", "running": "running", "stuck": "available",
	}, at(10), at(10.1), false)

	// t=20s: "lost" is gone, far sooner than a minute of retention allows.
	tr.observe([]string{"lost", "running", "stuck"}, map[string]string{"running": "running", "stuck": "available"},
		at(20), at(20.1), false)
	// t=100s: "late" is gone too, but it was last seen alive at 10s, and 100s is
	// past 10s + retention: retention could have removed it, had it finished
	// between checks.
	tr.observe([]string{"late", "running", "stuck"}, map[string]string{"running": "succeeded", "stuck": "available"},
		at(100), at(100.1), false)

	if !slices.Equal(tr.lost, []string{"lost"}) {
		t.Errorf("lost = %v, want [lost]", tr.lost)
	}
	if !slices.Equal(tr.unverifiable, []string{"late"}) {
		t.Errorf("unverifiable = %v, want [late]", tr.unverifiable)
	}
	if tr.succeeded != 2 {
		t.Errorf("succeeded = %d, want 2 (retired and running)", tr.succeeded)
	}
	// A retired job's later attempt rows must not bring it back as a new job.
	if tr.track("retired", "fast", at(101)) {
		t.Error("track re-followed a job it saw finish")
	}

	// The final pass, after the drain: "stuck" is still waiting.
	tr.observe([]string{"stuck"}, map[string]string{"stuck": "available"}, at(200), at(200.1), true)
	if !slices.Equal(tr.stuck, []string{"stuck"}) {
		t.Errorf("stuck = %v, want [stuck]", tr.stuck)
	}
	if len(tr.live) != 0 {
		t.Errorf("the final pass left %d jobs live, want 0", len(tr.live))
	}
}

// TestSoakDetectsRepeatedEffect proves the effects check: a job that sent two
// keys, a key that is not the job's effect key, and a succeeded effect job with
// no key at all are each a violation.
func TestSoakDetectsRepeatedEffect(t *testing.T) {
	t.Parallel()

	clean := map[string]*effectRecord{
		"a": {key: "a:effect", calls: 2},
		"b": {key: "b:effect", calls: 1},
	}
	if c := judgeEffects(clean, []string{"a", "b"}); c.Verdict != VerdictPass || c.Violations != 0 {
		t.Fatalf("clean records: %+v, want a pass", c)
	}

	cases := []struct {
		name      string
		records   map[string]*effectRecord
		succeeded []string
	}{
		{"two keys", map[string]*effectRecord{"a": {key: "a:effect", extra: []string{"a:effect2"}, calls: 2}}, nil},
		{"wrong key", map[string]*effectRecord{"a": {key: "b:effect", calls: 1}}, nil},
		{"succeeded with none", map[string]*effectRecord{}, []string{"a"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := judgeEffects(tc.records, tc.succeeded)
			if c.Verdict != VerdictFail || c.Violations != 1 {
				t.Errorf("%+v, want a failure with one violation", c)
			}
			if c.Name != checkEffectsOnce {
				t.Errorf("Name = %q, want %q", c.Name, checkEffectsOnce)
			}
		})
	}
}

// TestSoakDetectsOrphanedDomainRow proves the transactional-enqueue judgment: a
// commit needs both the domain row and the job, a rollback or a failure before
// COMMIT neither, and an ambiguous COMMIT either both or neither.
func TestSoakDetectsOrphanedDomainRow(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name           string
		r              txResolution
		wantConsistent bool
		wantLanded     bool
	}{
		{"commit, both", txResolution{mode: txCommitted, domain: true, job: true}, true, true},
		{"commit, domain row without its job", txResolution{mode: txCommitted, domain: true}, false, false},
		{"commit, job without its domain row", txResolution{mode: txCommitted, job: true}, false, false},
		{"rollback, neither", txResolution{mode: txRolledBack}, true, false},
		{"rollback, the job survived", txResolution{mode: txRolledBack, job: true}, false, false},
		{"failed before commit, the domain row survived", txResolution{mode: txFailed, domain: true}, false, false},
		{"ambiguous, both", txResolution{mode: txAmbiguous, domain: true, job: true}, true, true},
		{"ambiguous, neither", txResolution{mode: txAmbiguous}, true, false},
		{"ambiguous, one", txResolution{mode: txAmbiguous, domain: true}, false, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			consistent, landed := judgeTx(tc.r)
			if consistent != tc.wantConsistent || landed != tc.wantLanded {
				t.Errorf("judgeTx = (consistent %v, landed %v), want (%v, %v)",
					consistent, landed, tc.wantConsistent, tc.wantLanded)
			}
		})
	}
}

// TestSoakFollowUpsCheck proves the follow-up check: each succeeded fan-out or
// group parent has exactly one child per slot, a group parent exactly one
// continuation, and that continuation finished.
func TestSoakFollowUpsCheck(t *testing.T) {
	t.Parallel()

	full := func(continuation string) map[int]slotCount {
		m := map[int]slotCount{0: {1, "c0"}, 1: {1, "c1"}, 2: {1, "c2"}}
		if continuation != "" {
			m[continuationIndex] = slotCount{1, continuation}
		}
		return m
	}
	parents := map[string]string{"f": behaviorFanOut, "b": behaviorGroup}

	ok := judgeFollowUps(parents, map[string]map[int]slotCount{"f": full(""), "b": full("k")}, nil)
	if ok.Verdict != VerdictPass || ok.Checked != 2 {
		t.Fatalf("complete follow-ups: %+v, want a pass over 2 parents", ok)
	}

	missing := full("")
	delete(missing, 1)
	twice := full("k")
	twice[2] = slotCount{2, "c2"}
	cases := []struct {
		name     string
		children map[string]map[int]slotCount
		stuck    map[string]bool
	}{
		{"a missing child", map[string]map[int]slotCount{"f": missing, "b": full("k")}, nil},
		{"a child twice", map[string]map[int]slotCount{"f": full(""), "b": twice}, nil},
		{"no continuation", map[string]map[int]slotCount{"f": full(""), "b": full("")}, nil},
		{
			"an unfinished continuation",
			map[string]map[int]slotCount{"f": full(""), "b": full("k")},
			map[string]bool{"k": true},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if c := judgeFollowUps(parents, tc.children, tc.stuck); c.Verdict != VerdictFail || c.Violations != 1 {
				t.Errorf("%+v, want a failure with one violation", c)
			}
		})
	}
}
