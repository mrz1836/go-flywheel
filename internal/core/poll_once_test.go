package core

import "context"

// pollOnce claims one batch into the pool and dispatches it *to completion*,
// returning the batch size and the errors its attempts produced, joined.
//
// It is a synchronous seam for the tests of a batch and of the pool, and the
// dispatch loop deliberately does not call it: waiting for the whole batch is
// precisely the barrier the pool exists to remove. A test that means "run one
// attempt" calls StepRunner.
func (r *Runner) pollOnce(ctx context.Context) (int, error) {
	reserved, err := r.pool.reserve(ctx, r.claimLimit())
	if err != nil {
		return 0, err
	}

	// pollOnce is limiter-agnostic: it is a test seam for one claim-to-completion,
	// and a Grant would need its own accounting here for no gain. It passes a zero
	// grant, so no permit is attached and releasePermits is a no-op throughout.
	claimed, claimErr := r.claimAndDispatch(ctx, r.claimable(ctx), reserved, Grant{})
	if waitErr := r.pool.waitIdle(ctx); waitErr != nil {
		return claimed, waitErr
	}
	if claimErr != nil {
		return claimed, claimErr
	}
	return claimed, r.pool.takeErr()
}
