package core

import (
	"context"
	"log/slog"
	"time"
)

// defaultLimiterStarvationInterval is how long a gated runner may be fully
// denied while holding in-flight work on the same resource before it warns,
// when RunnerConfig.LimiterStarvationInterval is left zero.
const defaultLimiterStarvationInterval = 30 * time.Second

// starvationInterval resolves the starvation-warning threshold: an explicit
// positive value as given, a negative one as disabled, and zero as the default.
func (r *Runner) starvationInterval() time.Duration {
	switch {
	case r.cfg.LimiterStarvationInterval < 0:
		return 0
	case r.cfg.LimiterStarvationInterval > 0:
		return r.cfg.LimiterStarvationInterval
	}
	return defaultLimiterStarvationInterval
}

// starvationTracker is one dispatch loop's coordinator-deadlock heuristic. It is
// loop-local, like pollBackoff: a field would be shared state the drain path could
// reach into for no reason.
//
// It watches for the misconfiguration the resource-per-runner design otherwise
// prevents structurally — coordinators and the children they dispatch on one gated
// runner sharing a resource, where the coordinators fill every permit and the
// children can never acquire one, so the queue looks busy and does no work. It is
// a heuristic, not a proof: it fires when the limiter has denied every
// claim for a threshold while this runner holds in-flight jobs on the same
// resource, which is that shape's signature.
type starvationTracker struct {
	// firstDeniedAt is when the current unbroken run of denials began; zero when
	// the last admission was a grant. lastWarnedAt rate-limits the warning to one
	// per threshold across a sustained spell.
	firstDeniedAt time.Time
	lastWarnedAt  time.Time
}

// granted clears the denial streak: a claim got through, so the runner is making
// progress and any prior starvation spell is over.
func (s *starvationTracker) granted() {
	s.firstDeniedAt = time.Time{}
	s.lastWarnedAt = time.Time{}
}

// denied records one zero grant and warns when the streak has outlasted the
// threshold while in-flight work holds the resource. A denial with nothing in
// flight is not starvation — there is no coordinator holding a permit — so it
// resets the streak rather than accumulating toward a false warning.
func (s *starvationTracker) denied(ctx context.Context, r *Runner) {
	threshold := r.starvationInterval()
	if threshold <= 0 {
		return
	}
	inFlight := r.pool.inFlight()
	if inFlight <= 0 {
		s.firstDeniedAt = time.Time{}
		return
	}
	now := processNow(ctx)
	if s.firstDeniedAt.IsZero() {
		s.firstDeniedAt = now
		return
	}
	if now.Sub(s.firstDeniedAt) <= threshold {
		return
	}
	if !s.lastWarnedAt.IsZero() && now.Sub(s.lastWarnedAt) < threshold {
		return
	}
	s.lastWarnedAt = now
	r.cfg.Logger.WarnContext(ctx,
		"jobs: gated runner may be starved; the limiter has denied every claim while jobs are in flight on the same resource",
		slog.String("resource", r.cfg.Resource),
		slog.Int("in_flight", inFlight),
		slog.Duration("denied_for", now.Sub(s.firstDeniedAt)),
	)
}

// admitAction is what the pre-claim gate decided for one iteration.
type admitAction int

const (
	// admitProceed claims admission.toClaim jobs against admission.grant. It is
	// also the no-limiter and the fail-open outcome, both of which claim the whole
	// reservation holding no permits (a zero grant).
	admitProceed admitAction = iota
	// admitPark means the grant was zero: park admission.wait, then poll again.
	admitPark
	// admitPollErr means the Limiter failed under fail-closed: route admission.err
	// through the poll-error ladder, then poll again.
	admitPollErr
)

// admission is the pre-claim gate's decision for one iteration.
type admission struct {
	action  admitAction
	toClaim int
	grant   Grant
	wait    time.Duration
	err     error
}

// admit consults the Limiter for the reservation the loop already holds and
// returns what to do with it, having handed back every pool slot the decision
// does not use so pool.held never strands a reservation behind a denial.
//
// Acquire runs on ctx, not the loop context: Stop must not cancel a limiter's
// database transaction mid-flight, exactly as it must not cancel a Dequeue. The
// grant is acquired against ctx so it is honored regardless of Stop; the loop
// sleeps on the loop context so Stop still ends a park promptly.
//
// The four outcomes and their pool accounting:
//
//   - no Limiter, or fail-open on error: proceed with the whole reservation and a
//     zero grant, so claimAndDispatch attaches no permit to any job.
//   - fail-closed on error: release the whole reservation, route the error through
//     the poll-error ladder.
//   - zero grant: release the whole reservation, park on the retry hint.
//   - partial or full grant: release the pool slots the grant did not cover, claim
//     the rest against the grant.
func (r *Runner) admit(ctx context.Context, reserved int) admission {
	if r.cfg.Limiter == nil {
		return admission{action: admitProceed, toClaim: reserved}
	}
	g, err := r.cfg.Limiter.Acquire(ctx, r.cfg.Resource, reserved)
	switch {
	case err != nil && r.limiterFailOpen():
		r.cfg.Logger.WarnContext(ctx, "jobs: limiter failed; admitting anyway",
			slog.String("resource", r.cfg.Resource), slog.Any("error", err))
		return admission{action: admitProceed, toClaim: reserved}
	case err != nil:
		r.pool.release(reserved)
		return admission{action: admitPollErr, err: err}
	case g.N <= 0:
		r.pool.release(reserved)
		return admission{action: admitPark, wait: orDuration(g.RetryAfter, r.cfg.PollInterval)}
	default:
		// A conforming Limiter never grants more than asked, so toClaim is g.N; the
		// min guards a misbehaving one from claiming past the pool. The surplus pool
		// slots are released now; surplus permits (only a misbehaving limiter grants
		// any) are released by claimAndDispatch as the claim's unused remainder.
		toClaim := min(reserved, g.N)
		if surplus := reserved - toClaim; surplus > 0 {
			r.pool.release(surplus)
		}
		return admission{action: admitProceed, toClaim: toClaim, grant: g}
	}
}

// limiterFailOpen reports whether a limiter error is bypassed rather than treated
// as a denial. The config field is inverted — its zero value is fail-open, the
// documented default — so no defaulting code is needed.
func (r *Runner) limiterFailOpen() bool { return !r.cfg.LimiterFailClosed }

// releasePermits hands n of a grant's permits back to the Limiter, on a context
// detached from cancellation so a drain that cancels the worker still returns the
// permit rather than leaking it to the limiter's TTL. It is a no-op without a
// Limiter or for a non-positive n, so the nil-limiter and zero-grant paths call it
// unconditionally.
func (r *Runner) releasePermits(ctx context.Context, grant Grant, n int) {
	if r.cfg.Limiter == nil || n <= 0 {
		return
	}
	r.cfg.Limiter.Release(context.WithoutCancel(ctx), Grant{
		Resource: grant.Resource, N: n, Token: grant.Token, ExpiresAt: grant.ExpiresAt,
	})
}
