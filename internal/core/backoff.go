package core

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/mrz1836/go-foundation/backoff"
)

const backoffJitterSpread = 0.5 // ±25% — the jitter multiplier spans [0.75, 1.25).

// sleep waits d out, reporting ctx's error when the wait was cut short.
func sleep(ctx context.Context, d time.Duration) error {
	return sleepUnlessWoken(ctx, d, nil, nil)
}

// sleepUnlessWoken is sleep that also ends, with no error, when woken closes or owing
// has a token, which it takes. A nil channel never ends it.
func sleepUnlessWoken(ctx context.Context, d time.Duration, woken, owing <-chan struct{}) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	case <-woken:
		return nil
	case <-owing:
		return nil
	}
}

// pollBackoff is one dispatch loop's poll-failure ladder.
//
// It is loop-local rather than a Runner field on purpose: two invocations of the
// loop have independent ladders, and a field would be shared state for the drain
// path to reach into for no reason.
type pollBackoff struct{ failures int }

// reset clears the ladder, which a successful poll does immediately.
func (b *pollBackoff) reset() { b.failures = 0 }

// next records one failure and reports how long to wait, plus whether the ladder
// has reached its ceiling.
//
// Saturation is computed from the un-jittered rung, so it is a property of the
// failure count alone: the ladder saturates on failure ceil(log2(maxDelay/base))
// + 1, deterministically. That is what lets RunUntilIdle give up after a fixed
// number of attempts rather than depending on a deadline it may not have.
func (b *pollBackoff) next(base, maxDelay time.Duration) (time.Duration, bool) {
	b.failures++
	rung := expBackoff(base, maxDelay, b.failures)
	return jittered(rung), rung >= maxDelay
}

// backoff is the exponential retry delay with ±25% jitter.
func (r *Runner) backoff(attempt int) time.Duration {
	return jittered(expBackoff(r.cfg.RetryBackoffBase, r.cfg.MaxRetryBackoff, attempt))
}

// jittered spreads d by ±25%. It is the one jitter this package applies — the
// retry ladder and the poll ladder share it, so there is a single spread to
// reason about.
func jittered(d time.Duration) time.Duration {
	spread := (1.0 - backoffJitterSpread/2) + rand.Float64()*backoffJitterSpread //nolint:gosec // jitter, not security
	return time.Duration(float64(d) * spread)
}

// expBackoff is the exponential retry ladder shared by the Runner's
// configurable backoff and the driver's fallback: base, doubling once per
// attempt past the first, capped at maxDelay.
func expBackoff(base, maxDelay time.Duration, attempt int) time.Duration {
	return backoff.Exponential(base, maxDelay, attempt)
}

// defaultBackoff is the fallback retry delay when the Runner supplied none.
func defaultBackoff(attempt int) time.Duration {
	return expBackoff(time.Second, time.Minute, attempt)
}
