package core

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// OverlapPolicy is what a periodic schedule does with a bucket that comes due
// while an earlier fire of the schedule is still live (PeriodicSpec.Overlap).
type OverlapPolicy string

// The overlap policies.
const (
	// OverlapAllow fires every bucket, whether or not an earlier fire of the
	// schedule still runs. It is the default; the empty value allows too.
	OverlapAllow OverlapPolicy = "allow"
	// OverlapSkip skips a bucket that comes due while an earlier fire of the
	// schedule is live (available, scheduled, running, retryable, paused, or held),
	// and moves the schedule on to its next fire. The skipped bucket is never
	// enqueued later.
	//
	// Each fire carries the unique active key "flywheel:periodic:" followed by
	// the slug (see InsertOpts.UniqueActiveKey), so the database's unique index
	// refuses a second live fire: two Schedulers ticking the schedule at once
	// leave at most one, and a tick needs no read to tell. TriggerPeriodic's run
	// carries the key too, and is refused while a fire is live.
	//
	// What the key does not reach: fires enqueued before the schedule switched
	// to OverlapSkip carry no key, so the first fire after the switch does not
	// wait for them; and the follow-ups and continuations a fire's job
	// enqueues carry none either, so they never hold the schedule.
	//
	// With CatchUpMissed, a catch-up enqueues only the oldest bucket it would
	// replay, and skips the later ones, also when that fire has already finished.
	// Buckets whose fires have expired by then (the kind's ExpiresIn) don't count:
	// each is enqueued and ends as expired, and the first with time left runs.
	// Pair OverlapSkip with CatchUpLatest to fire the newest instead.
	OverlapSkip OverlapPolicy = "skip"
)

// CatchUpPolicy is which of the buckets a schedule missed it fires when it is
// next due (PeriodicSpec.CatchUp). A schedule misses buckets while no
// Scheduler runs, while a leader takeover is under way, or when its cursor
// falls behind.
type CatchUpPolicy string

// The catch-up policies.
const (
	// CatchUpMissed fires the most recent missed buckets, each with its own due
	// time: up to PeriodicSpec.MaxCatchUp, or SchedulerConfig.BackfillCap when
	// that is zero. It is the default; the empty value catches up too.
	CatchUpMissed CatchUpPolicy = "missed"
	// CatchUpLatest fires only the most recent due bucket, however many were
	// missed: a sync or a sweep that only needs to have run since.
	CatchUpLatest CatchUpPolicy = "latest"
	// CatchUpNone fires the most recent due bucket only while it is barely
	// late, and otherwise skips it and resumes at the next fire: a report meant
	// for 09:00 that should not arrive at 14:00 after an outage.
	//
	// Barely late is within the Scheduler's grace: the longest of one minute,
	// twice SchedulerConfig.TickInterval, and, with the election on,
	// LeaderLease plus LeaderPollInterval, so a restart or a leader takeover
	// does not drop a fire that was due a moment before. It is one minute at the
	// defaults. A schedule whose interval is shorter than the grace never has a
	// bucket that late, so for it CatchUpNone is CatchUpLatest.
	CatchUpNone CatchUpPolicy = "none"
)

// maxCatchUpLimit is the largest PeriodicSpec.MaxCatchUp, which bounds what one
// fire allocates and enqueues whatever a definition's row says.
const maxCatchUpLimit = 1000

// periodicActiveKeyPrefix starts the unique active key each fire of an
// OverlapSkip schedule carries; the slug follows it.
const periodicActiveKeyPrefix = "flywheel:periodic:"

// minCatchUpGrace is the shortest grace a CatchUpNone bucket fires within
// (configureCatchUpGrace).
const minCatchUpGrace = time.Minute

// The reasons a skipped-fire line names.
const (
	skipReasonOverlap = "overlap"
	skipReasonCatchUp = "catch-up"
)

// errPeriodicUnknownPolicy is returned when a periodic definition's row names a
// policy this release does not know: a row edited by hand, or written by a
// later release. Its fire, and a manual run, fail rather than guess.
var errPeriodicUnknownPolicy = errors.New("jobs: periodic has an unknown policy")

// validatePolicies checks s's overlap and catch-up policies and MaxCatchUp,
// returning a *ValidationError naming the field it refuses.
func (s PeriodicSpec) validatePolicies() error {
	switch s.Overlap {
	case "", OverlapAllow, OverlapSkip:
	default:
		return newValidationError("overlap",
			fmt.Sprintf("%q is neither %q nor %q", s.Overlap, OverlapAllow, OverlapSkip))
	}
	switch s.CatchUp {
	case "", CatchUpMissed, CatchUpLatest, CatchUpNone:
	default:
		return newValidationError("catch_up",
			fmt.Sprintf("%q is not %q, %q, or %q", s.CatchUp, CatchUpMissed, CatchUpLatest, CatchUpNone))
	}
	switch {
	case s.MaxCatchUp < 0 || s.MaxCatchUp > maxCatchUpLimit:
		return newValidationError("max_catch_up", fmt.Sprintf("must be between 0 and %d", maxCatchUpLimit))
	case s.MaxCatchUp > 0 && s.catchUpPolicy() != CatchUpMissed:
		return newValidationError("max_catch_up",
			fmt.Sprintf("applies only to %q: %q fires one bucket at most", CatchUpMissed, s.CatchUp))
	}
	return nil
}

// overlapPolicy is s's overlap policy, the empty value as its default.
func (s PeriodicSpec) overlapPolicy() OverlapPolicy {
	if s.Overlap == "" {
		return OverlapAllow
	}
	return s.Overlap
}

// catchUpPolicy is s's catch-up policy, the empty value as its default.
func (s PeriodicSpec) catchUpPolicy() CatchUpPolicy {
	if s.CatchUp == "" {
		return CatchUpMissed
	}
	return s.CatchUp
}

// periodicPolicy is a definition's policies, as its row stores them, checked.
type periodicPolicy struct {
	overlap    OverlapPolicy
	catchUp    CatchUpPolicy
	maxCatchUp int
}

// policyOf reads row's policies. An empty value is its default, as the columns'
// defaults are; a value this release does not know is errPeriodicUnknownPolicy.
func policyOf(row jobPeriodicRow) (periodicPolicy, error) {
	p := periodicPolicy{
		overlap: OverlapPolicy(row.OverlapPolicy), catchUp: CatchUpPolicy(row.CatchUpPolicy), maxCatchUp: row.MaxCatchUp,
	}
	switch p.overlap {
	case "":
		p.overlap = OverlapAllow
	case OverlapAllow, OverlapSkip:
	default:
		return periodicPolicy{}, fmt.Errorf("%w: %q: overlap_policy %q", errPeriodicUnknownPolicy, row.Slug, row.OverlapPolicy)
	}
	switch p.catchUp {
	case "":
		p.catchUp = CatchUpMissed
	case CatchUpMissed, CatchUpLatest, CatchUpNone:
	default:
		return periodicPolicy{}, fmt.Errorf("%w: %q: catch_up_policy %q", errPeriodicUnknownPolicy, row.Slug, row.CatchUpPolicy)
	}
	return p, nil
}

// limit is the most buckets one fire of a definition with policy p enqueues:
// one for CatchUpLatest and CatchUpNone; for CatchUpMissed its MaxCatchUp,
// held to maxCatchUpLimit, or backfillCap when that is not positive. The
// bucket arithmetic allocates no more than this, so a row edited by hand cannot
// make one fire build an unbounded list.
func (p periodicPolicy) limit(backfillCap int) int {
	switch {
	case p.catchUp != CatchUpMissed:
		return 1
	case p.maxCatchUp <= 0:
		return backfillCap
	default:
		return min(p.maxCatchUp, maxCatchUpLimit)
	}
}

// periodicActiveKey is the unique active key every fire of slug's OverlapSkip
// schedule carries.
func periodicActiveKey(slug string) string {
	return periodicActiveKeyPrefix + slug
}

// configureCatchUpGrace sets how late a CatchUpNone bucket may be and still
// fire: the longest of minCatchUpGrace, two tick intervals, and, with the
// election on, a takeover's lease plus poll interval. A tick sees a bucket a
// moment after it comes due, and a restart or a takeover delays that tick
// further; a grace shorter than those would drop a fire that was on time. It
// runs after configureElection, which builds the elector it reads.
func (s *Scheduler) configureCatchUpGrace() {
	grace := max(minCatchUpGrace, 2*s.tickInterval)
	if s.elector != nil {
		grace = max(grace, s.elector.lease+s.elector.poll)
	}
	s.catchUpGrace = grace
}

// logSkipped logs, at debug, one bucket of slug a policy skipped, and why.
func (s *Scheduler) logSkipped(ctx context.Context, slug string, bucket time.Time, reason string) {
	s.logger.DebugContext(ctx, "jobs: periodic fire skipped", "slug", slug, "bucket", bucket.UTC(), "reason", reason)
}
