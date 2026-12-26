package core

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// dbLimiterCtx wraps ctx with a manual clock so a DBLimiter test drives refill and
// hold expiry deterministically.
func dbLimiterCtx(clk *manualClock) context.Context {
	return clock.WithClock(context.Background(), clk)
}

// --- construction ------------------------------------------------------------

// TestDBLimiterConstructorValidation proves a configuration that could never admit
// work is rejected at construction rather than surfacing as a silent zero budget.
func TestDBLimiterConstructorValidation(t *testing.T) {
	t.Parallel()
	db := newDB(t)

	_, err := NewDBLimiter(nil, DBLimiterConfig{})
	require.Error(t, err, "a nil db is rejected")

	for name, cfg := range map[string]DBLimiterConfig{
		"negative rate":              {Rate: -1},
		"rate without interval":      {Rate: 10},
		"max concurrent without ttl": {MaxConcurrent: 5},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := NewDBLimiter(db, cfg)
			require.Error(t, err)
		})
	}

	_, err = NewDBLimiter(db, DBLimiterConfig{Rate: 10, Interval: time.Second, MaxConcurrent: 5, HoldTTL: time.Minute})
	require.NoError(t, err, "a complete config constructs")
}

// TestDBLimiterShortCircuitsWhenUnbounded proves an all-off limiter grants without
// touching the database — no bucket row, no round trip.
func TestDBLimiterShortCircuitsWhenUnbounded(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	lim, err := NewDBLimiter(db, DBLimiterConfig{})
	require.NoError(t, err)

	g, err := lim.Acquire(context.Background(), "r", 7)
	require.NoError(t, err)
	assert.Equal(t, 7, g.N, "an unbounded limiter grants the whole ask")

	buckets := countRows(t, db, "limiter_buckets")
	assert.Zero(t, buckets, "no bucket row is created when both caps are off")
}

// --- the same budget under the SQLite write-lock ---------------------------

// TestDBLimiterRateBudgetOnSQLite runs the rate path on a single-connection
// in-memory SQLite database — where the one-connection pool serializes writers in
// place of the FOR UPDATE the limiter omits on SQLite — and asserts the budget is
// enforced exactly as it would be on Postgres.
func TestDBLimiterRateBudgetOnSQLite(t *testing.T) {
	t.Parallel()
	db := newSingleConnMemoryDB(t)
	clk := newManualClock(time.Unix(1_000_000, 0))
	ctx := dbLimiterCtx(clk)

	lim, err := NewDBLimiter(db, DBLimiterConfig{Rate: 3, Interval: time.Second, Burst: 3})
	require.NoError(t, err)

	g, err := lim.Acquire(ctx, "provider:x", 10)
	require.NoError(t, err)
	assert.Equal(t, 3, g.N, "the initial burst is capped at Burst")

	g, err = lim.Acquire(ctx, "provider:x", 10)
	require.NoError(t, err)
	assert.Zero(t, g.N, "a drained bucket grants nothing")
	assert.Positive(t, g.RetryAfter, "a rate-bound denial hints when to retry")

	clk.advance(time.Second) // one interval refills the whole burst
	g, err = lim.Acquire(ctx, "provider:x", 10)
	require.NoError(t, err)
	assert.Equal(t, 3, g.N, "the budget refills at Rate under the write-lock")
}

// TestDBLimiterConcurrencyBudgetOnSQLite proves the concurrency ceiling and its
// Release path work under the same write-lock.
func TestDBLimiterConcurrencyBudgetOnSQLite(t *testing.T) {
	t.Parallel()
	db := newSingleConnMemoryDB(t)
	ctx := context.Background()
	lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 3, HoldTTL: time.Minute})
	require.NoError(t, err)

	g1, err := lim.Acquire(ctx, "r", 2)
	require.NoError(t, err)
	require.Equal(t, 2, g1.N)
	require.NotEmpty(t, g1.Token, "a concurrency grant carries a token")

	g2, err := lim.Acquire(ctx, "r", 2)
	require.NoError(t, err)
	require.Equal(t, 1, g2.N, "only one of the ceiling remained")

	g3, err := lim.Acquire(ctx, "r", 2)
	require.NoError(t, err)
	require.Zero(t, g3.N, "the ceiling is full")

	lim.Release(ctx, g1)
	g4, err := lim.Acquire(ctx, "r", 2)
	require.NoError(t, err)
	assert.Equal(t, 2, g4.N, "releasing g1 freed exactly two")
}

// --- inline expiry reclaim self-heals without a sweeper --------------------

// TestDBLimiterInlineReclaimSelfHeals is the crashed-holder case: a permit whose
// TTL has lapsed is reclaimed by the next Acquire itself — no sweeper — so a
// process that died holding capacity does not permanently reduce the budget.
func TestDBLimiterInlineReclaimSelfHeals(t *testing.T) {
	t.Parallel()
	db := newSingleConnMemoryDB(t)
	clk := newManualClock(time.Unix(1_000_000, 0))
	ctx := dbLimiterCtx(clk)
	lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 2, HoldTTL: time.Second})
	require.NoError(t, err)

	// Take the whole ceiling and then abandon the grant (a crashed holder).
	g1, err := lim.Acquire(ctx, "r", 2)
	require.NoError(t, err)
	require.Equal(t, 2, g1.N)

	g2, err := lim.Acquire(ctx, "r", 2)
	require.NoError(t, err)
	require.Zero(t, g2.N, "the ceiling is full while the holder is alive")

	// Its TTL lapses. The next Acquire reclaims it inline, before counting.
	clk.advance(2 * time.Second)
	g3, err := lim.Acquire(ctx, "r", 2)
	require.NoError(t, err)
	assert.Equal(t, 2, g3.N, "the lapsed reservation is reclaimed inline, with no sweeper")

	live := countRows(t, db, "limiter_holds WHERE resource = $1 AND n > 0 AND expires_at > $2", "r", clk.Now(ctx))
	assert.EqualValues(t, 1, live, "only the fresh grant's hold survives")
}

// --- Release: atomic, idempotent, partial ------------------------------------

// TestDBLimiterReleaseIsIdempotent proves a double or over-large Release cannot
// drive the held count negative, and that a partial release frees only its share.
func TestDBLimiterReleaseIsIdempotent(t *testing.T) {
	t.Parallel()
	db := newSingleConnMemoryDB(t)
	ctx := context.Background()
	lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 5, HoldTTL: time.Minute})
	require.NoError(t, err)

	g, err := lim.Acquire(ctx, "r", 4)
	require.NoError(t, err)
	require.Equal(t, 4, g.N)

	// Release two of the four, then release the whole grant twice more.
	lim.Release(ctx, Grant{Resource: "r", N: 2, Token: g.Token})
	lim.Release(ctx, g)
	lim.Release(ctx, g)

	// All four are back: the ceiling grants a fresh five.
	g2, err := lim.Acquire(ctx, "r", 5)
	require.NoError(t, err)
	assert.Equal(t, 5, g2.N, "every permit returned exactly once; none double-counted")
}

// --- Sweep: bounded reclamation of expired and drained holds -----------------

// TestDBLimiterSweepReapsExpiredAndDrained proves the host-driven sweeper deletes
// the holds Acquire's inline reclaim would eventually reach — an expired hold and
// a drained (n<=0) straggler — while leaving a live one alone.
func TestDBLimiterSweepReapsExpiredAndDrained(t *testing.T) {
	t.Parallel()
	db := newSingleConnMemoryDB(t)
	anchor := time.Unix(1_000_000, 0)
	ctx := dbLimiterCtx(newManualClock(anchor))
	lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 100, HoldTTL: time.Hour})
	require.NoError(t, err)

	live, err := lim.Acquire(ctx, "r", 1)
	require.NoError(t, err)
	expired, err := lim.Acquire(ctx, "r", 1)
	require.NoError(t, err)
	drained, err := lim.Acquire(ctx, "r", 1)
	require.NoError(t, err)

	// Age one hold past its TTL and drain another to n=0 directly.
	mustExec(t, db, `UPDATE limiter_holds SET expires_at = $1 WHERE token = $2`, anchor.Add(-time.Hour), expired.Token)
	mustExec(t, db, `UPDATE limiter_holds SET n = $1 WHERE token = $2`, 0, drained.Token)

	reclaimed, err := lim.Sweep(dbLimiterCtx(newManualClock(anchor)))
	require.NoError(t, err)
	assert.Equal(t, 2, reclaimed, "the expired and the drained holds are reaped")

	survivors := queryStringList(t, db, `SELECT token FROM limiter_holds`)
	assert.Equal(t, []string{live.Token}, survivors, "only the live hold survives")
}

// --- refill: whole tokens, exact carry, top-out snap ------------------------

// TestDBLimiterRefillBranches drives refill directly across its arms: rate off,
// no elapsed, a sub-token elapse that carries the fraction, a partial refill that
// advances refilled_at by the tokens' exact cost, reaching burst on a partial
// elapse, and a top-out past burstTime.
func TestDBLimiterRefillBranches(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	anchor := time.Unix(1_000_000, 0)

	t.Run("rate off is a no-op", func(t *testing.T) {
		t.Parallel()
		lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 1, HoldTTL: time.Minute}) // rate 0
		require.NoError(t, err)
		b := limiterBucketRow{Tokens: 2, RefilledAt: anchor}
		lim.refill(&b, anchor.Add(time.Hour))
		assert.Equal(t, 2, b.Tokens, "with rate limiting off, refill changes nothing")
		assert.Equal(t, anchor, b.RefilledAt)
	})

	t.Run("no elapsed time is a no-op", func(t *testing.T) {
		t.Parallel()
		lim, err := NewDBLimiter(db, DBLimiterConfig{Rate: 1, Interval: time.Second, Burst: 10})
		require.NoError(t, err)
		b := limiterBucketRow{Tokens: 2, RefilledAt: anchor}
		lim.refill(&b, anchor)
		assert.Equal(t, 2, b.Tokens)
		assert.Equal(t, anchor, b.RefilledAt)
	})

	t.Run("a sub-token elapse carries the fraction", func(t *testing.T) {
		t.Parallel()
		lim, err := NewDBLimiter(db, DBLimiterConfig{Rate: 1, Interval: time.Second, Burst: 10})
		require.NoError(t, err)
		b := limiterBucketRow{Tokens: 3, RefilledAt: anchor}
		lim.refill(&b, anchor.Add(100*time.Millisecond)) // < 1 token's worth
		assert.Equal(t, 3, b.Tokens, "no whole token accrued")
		assert.Equal(t, anchor, b.RefilledAt, "refilled_at is held so the fraction carries")
	})

	t.Run("a partial refill advances refilled_at by the tokens' exact cost", func(t *testing.T) {
		t.Parallel()
		lim, err := NewDBLimiter(db, DBLimiterConfig{Rate: 2, Interval: time.Second, Burst: 10})
		require.NoError(t, err)
		b := limiterBucketRow{Tokens: 0, RefilledAt: anchor}
		// 1.5s at 2/s => 3 whole tokens; refilled_at advances by exactly their cost (1.5s).
		lim.refill(&b, anchor.Add(1500*time.Millisecond))
		assert.Equal(t, 3, b.Tokens)
		assert.Equal(t, anchor.Add(1500*time.Millisecond), b.RefilledAt)
	})

	t.Run("reaching burst on a partial elapse snaps refilled_at", func(t *testing.T) {
		t.Parallel()
		lim, err := NewDBLimiter(db, DBLimiterConfig{Rate: 1, Interval: time.Second, Burst: 5})
		require.NoError(t, err)
		b := limiterBucketRow{Tokens: 4, RefilledAt: anchor}
		now := anchor.Add(time.Second) // one token accrues, reaching burst below burstTime
		lim.refill(&b, now)
		assert.Equal(t, 5, b.Tokens)
		assert.Equal(t, now, b.RefilledAt, "a full bucket has no fraction to keep")
	})

	t.Run("a top-out past burstTime fills the bucket", func(t *testing.T) {
		t.Parallel()
		lim, err := NewDBLimiter(db, DBLimiterConfig{Rate: 1, Interval: time.Second, Burst: 5})
		require.NoError(t, err)
		b := limiterBucketRow{Tokens: 0, RefilledAt: anchor}
		now := anchor.Add(time.Hour) // well past burstTime
		lim.refill(&b, now)
		assert.Equal(t, 5, b.Tokens, "the bucket fills to burst")
		assert.Equal(t, now, b.RefilledAt)
	})
}

// TestDBLimiterMonthlyQuotaHolds proves a large quota over a long interval still
// limits: 5,000 per 30 days, whose burst times interval is past an int64 of
// nanoseconds. Once spent it admits nothing a minute later, and by the 29th day
// it has refilled exactly what that much of the month earns.
func TestDBLimiterMonthlyQuotaHolds(t *testing.T) {
	t.Parallel()
	const (
		quota = 5000
		month = 30 * 24 * time.Hour
	)
	lim, err := NewDBLimiter(newDB(t), DBLimiterConfig{Rate: quota, Interval: month})
	require.NoError(t, err)
	start := time.Unix(1_000_000, 0).UTC()
	acquireAt := func(at time.Time, n int) Grant {
		t.Helper()
		g, err := lim.Acquire(clock.WithClock(context.Background(), clock.NewFixedClock(at)), "api", n)
		require.NoError(t, err)
		return g
	}

	require.Equal(t, quota, acquireAt(start, quota).N, "a new bucket is full")
	denied := acquireAt(start.Add(time.Minute), quota)
	assert.Zero(t, denied.N, "a spent monthly quota admits nothing a minute later")
	assert.Equal(t, month/quota-time.Minute, denied.RetryAfter, "the next token is one five-thousandth of the month away")
	assert.Equal(t, quota*29/30, acquireAt(start.Add(29*24*time.Hour), quota).N, "29 of 30 days refill 29/30 of the quota")
}

// TestDBLimiterRefillExtremes holds the refill to its arithmetic at the largest
// rates, bursts and intervals the configuration accepts.
func TestDBLimiterRefillExtremes(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	anchor := time.Unix(1_000_000, 0)
	const year = 365 * 24 * time.Hour
	for _, tc := range []struct {
		name            string
		cfg             DBLimiterConfig
		tokens          int
		elapsed         time.Duration
		want            int
		wantRefillAfter time.Duration
	}{
		{
			name: "a burst that takes longer than a Duration holds to fill",
			cfg:  DBLimiterConfig{Rate: 1, Interval: year, Burst: math.MaxInt},
			// Ten and a half years earn ten tokens and keep the half.
			elapsed: 10*year + year/2, want: 10, wantRefillAfter: 10 * year,
		},
		{
			name:    "the largest rate over the longest interval",
			cfg:     DBLimiterConfig{Rate: math.MaxInt, Interval: math.MaxInt64},
			elapsed: time.Hour, want: int(time.Hour), wantRefillAfter: time.Hour,
		},
		{
			name:   "tokens a refill would carry past the largest burst",
			cfg:    DBLimiterConfig{Rate: math.MaxInt, Interval: math.MaxInt64},
			tokens: math.MaxInt - 1, elapsed: time.Hour, want: math.MaxInt, wantRefillAfter: time.Hour,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			lim, err := NewDBLimiter(db, tc.cfg)
			require.NoError(t, err)
			b := limiterBucketRow{Tokens: tc.tokens, RefilledAt: anchor}
			lim.refill(&b, anchor.Add(tc.elapsed))
			assert.Equal(t, tc.want, b.Tokens)
			assert.Equal(t, anchor.Add(tc.wantRefillAfter), b.RefilledAt)
		})
	}
}

// --- Release: no-op guards and the errorless failure log --------------------

// TestDBLimiterReleaseGuardsAndLogsFailure proves Release is a no-op for a grant
// carrying no permit, and that a genuine failure is logged rather than returned —
// Release is errorless by contract, and the stranded capacity self-heals via TTL.
func TestDBLimiterReleaseGuardsAndLogsFailure(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 2, HoldTTL: time.Minute})
	require.NoError(t, err)
	ctx := context.Background()

	assert.NotPanics(t, func() {
		lim.Release(ctx, Grant{})                 // N <= 0
		lim.Release(ctx, Grant{N: 1, Token: ""})  // no token
		lim.Release(ctx, Grant{N: 0, Token: "t"}) // N <= 0 with a token
	}, "a grant carrying no permit is a no-op")

	g, err := lim.Acquire(ctx, "r", 1)
	require.NoError(t, err)
	require.Equal(t, 1, g.N)

	h := &captureHandler{}
	lim.log = slog.New(h)
	closeDB(t, db)
	assert.NotPanics(t, func() { lim.Release(ctx, g) })
	assert.True(t, h.has("flywheel: limiter release failed; capacity self-heals via TTL"),
		"a failed release is logged, not returned")
}

// --- lockBucket: the load-for-update miss -----------------------------------

// TestDBLimiterLockBucketSurfacesMissingRow proves the bucket lock surfaces a
// failed load — here a resource with no bucket row, so the read returns
// sql.ErrNoRows wrapped as a lock-bucket error.
func TestDBLimiterLockBucketSurfacesMissingRow(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 1, HoldTTL: time.Minute})
	require.NoError(t, err)

	_, _, err = lim.lockBucket(context.Background(), db, "no-such-resource")
	require.ErrorContains(t, err, "lock bucket")
}

// --- sweepBatch: empty, failed find, failed delete --------------------------

// TestDBLimiterSweepBatchBranches drives sweepBatch's three exits: an empty batch
// reaps nothing, a failed find is surfaced, and a failed delete is surfaced after
// the find selected rows.
func TestDBLimiterSweepBatchBranches(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	anchor := time.Unix(1_000_000, 0)

	t.Run("an empty batch reaps nothing", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 1, HoldTTL: time.Minute})
		require.NoError(t, err)
		n, err := lim.sweepBatch(ctx, anchor, 100)
		require.NoError(t, err)
		assert.Zero(t, n, "no expired holds means nothing deleted")
	})

	t.Run("a failed find is surfaced", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 1, HoldTTL: time.Minute})
		require.NoError(t, err)
		_, err = db.Exec(context.Background(), `DROP TABLE IF EXISTS limiter_holds`)
		require.NoError(t, err, "drop the holds table so the find fails")
		_, err = lim.sweepBatch(ctx, anchor, 100)
		require.ErrorContains(t, err, "find expired holds")
		_, err = lim.Sweep(ctx)
		require.ErrorContains(t, err, "find expired holds", "a pass ends at its first failed batch")
	})

	t.Run("a failed delete is surfaced", func(t *testing.T) {
		t.Parallel()
		db := newSingleConnMemoryDB(t)
		lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 5, HoldTTL: time.Minute})
		require.NoError(t, err)

		g, err := lim.Acquire(dbLimiterCtx(newManualClock(anchor)), "r", 1)
		require.NoError(t, err)
		require.NotEmpty(t, g.Token)
		// Expire the hold so the find selects it, then fail the delete.
		mustExec(t, db, `UPDATE limiter_holds SET expires_at = $1 WHERE token = $2`, anchor.Add(-time.Hour), g.Token)
		hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if sqlVerb(query) == "DELETE" {
				return errors.New("delete refused")
			}
			return nil
		}})

		_, err = lim.sweepBatch(dbLimiterCtx(newManualClock(anchor)), anchor, 100)
		require.ErrorContains(t, err, "delete expired holds: delete refused")
	})
}

// --- Acquire / Sweep / RunSweeper failure and lifecycle branches ------------

// TestDBLimiterAcquireSurfacesDBError proves a failed Acquire round trip is
// surfaced fail-closed: the error is returned and the grant is empty, so a
// database fault cannot silently admit work past the ceiling.
func TestDBLimiterAcquireSurfacesDBError(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 2, HoldTTL: time.Minute})
	require.NoError(t, err)
	closeDB(t, db)

	g, err := lim.Acquire(context.Background(), "r", 1)
	require.Error(t, err, "a failed acquire is surfaced")
	assert.Zero(t, g.N, "a failed acquire grants nothing (fail-closed)")
}

// TestDBLimiterSweepHonorsCancellation proves Sweep checks the context between
// batches and reports the cancellation rather than looping.
func TestDBLimiterSweepHonorsCancellation(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 1, HoldTTL: time.Minute})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = lim.Sweep(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

// TestDBLimiterRunSweeperStopsOnContextCancel proves the host-driven sweeper loop
// reaps expired holds on its interval, pass after pass, and returns cleanly when
// its context is cancelled.
func TestDBLimiterRunSweeperStopsOnContextCancel(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	lim, err := NewDBLimiter(db, DBLimiterConfig{
		MaxConcurrent: 1, HoldTTL: time.Minute, SweepInterval: time.Millisecond,
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); lim.RunSweeper(ctx) }()

	// The second hold expires only once the first is reaped, so a later pass than
	// the first must reap it.
	for _, resource := range []string{"first", "second"} {
		g, err := lim.Acquire(context.Background(), resource, 1)
		require.NoError(t, err)
		mustExec(t, db, `UPDATE limiter_holds SET expires_at = $1 WHERE token = $2`, time.Now().Add(-time.Hour), g.Token)
		require.Eventually(t, func() bool {
			return countRows(t, db, "limiter_holds WHERE resource = $1", resource) == 0
		}, 10*time.Second, 2*time.Millisecond, "the sweeper reaps the %s expired hold", resource)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunSweeper did not return after context cancel")
	}
}
