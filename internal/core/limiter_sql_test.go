package core

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file pin what DBLimiter's statements do with the rows: the
// acquire's seed, lock, reclaim, count, bucket write and hold, a release's
// decrement and delete, and the hold sweep. They run on a SQLite file in WAL
// mode here, so concurrent acquires really contend for the write lock, and on
// PostgreSQL, with text and with uuid ids, in limiter_sql_pg_test.go.

func TestDBLimiterStatements(t *testing.T) {
	t.Parallel()
	dbLimiterSuite(t, walFileOpener)
}

// limiterBucket reads resource's bucket row.
func limiterBucket(t *testing.T, db Executor, resource string) limiterBucketRow {
	t.Helper()
	var row limiterBucketRow
	require.NoError(t, db.QueryRow(context.Background(), `SELECT resource, tokens, refilled_at, updated_at, `+
		`max_concurrent_override, rate_override, burst_override FROM limiter_buckets WHERE resource = $1 LIMIT 1`,
		resource).Scan(&row.Resource, &row.Tokens, &row.RefilledAt, &row.UpdatedAt,
		&row.MaxConcurrentOverride, &row.RateOverride, &row.BurstOverride))
	return row
}

// limiterHolds reads resource's hold rows, by token.
func limiterHolds(t *testing.T, db Executor, resource string) map[string]limiterHoldRow {
	t.Helper()
	rows, err := db.Query(context.Background(),
		`SELECT token, resource, n, expires_at FROM limiter_holds WHERE resource = $1`, resource)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	out := map[string]limiterHoldRow{}
	for rows.Next() {
		var r limiterHoldRow
		require.NoError(t, rows.Scan(&r.Token, &r.Resource, &r.N, &r.ExpiresAt))
		out[r.Token] = r
	}
	require.NoError(t, rows.Err())
	return out
}

// dbLimiterSuite pins what each of DBLimiter's statements does with the rows,
// on db's dialect.
func dbLimiterSuite(t *testing.T, open dbOpener) {
	t.Helper()

	t.Run("concurrent acquires never pass the concurrency cap", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		lim := newTestDBLimiter(t, db, DBLimiterConfig{MaxConcurrent: 4, HoldTTL: time.Minute})
		var (
			wg      sync.WaitGroup
			mu      sync.Mutex
			granted int
			errs    []error
		)
		for range 16 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				g, err := lim.Acquire(context.Background(), "concurrent", 1)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					errs = append(errs, err)
					return
				}
				granted += g.N
			}()
		}
		wg.Wait()
		require.Empty(t, errs)
		assert.Equal(t, 4, granted, "sixteen acquirers share a cap of four")
		assert.EqualValues(t, 4, heldPermits(t, db, "concurrent"))
	})

	t.Run("a partial release decrements the hold and leaves the bucket alone", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		lim := newTestDBLimiter(t, db, DBLimiterConfig{MaxConcurrent: 5, HoldTTL: time.Minute})
		g, err := lim.Acquire(atLimiterTime(0), "partial", 3)
		require.NoError(t, err)
		require.Equal(t, 3, g.N)
		bucket := limiterBucket(t, db, "partial")
		hold := limiterHolds(t, db, "partial")[g.Token]

		lim.Release(atLimiterTime(time.Second), Grant{Resource: "partial", N: 1, Token: g.Token})
		after := limiterHolds(t, db, "partial")
		require.Contains(t, after, g.Token)
		assert.Equal(t, 2, after[g.Token].N, "the hold keeps what was not released")
		assert.True(t, hold.ExpiresAt.Equal(after[g.Token].ExpiresAt), "and its expiry")
		got := limiterBucket(t, db, "partial")
		assert.True(t, bucket.UpdatedAt.Equal(got.UpdatedAt), "a release does not touch the bucket: %v", got.UpdatedAt)
		assert.True(t, bucket.RefilledAt.Equal(got.RefilledAt))
		assert.Equal(t, bucket.Tokens, got.Tokens)

		lim.Release(atLimiterTime(2*time.Second), Grant{Resource: "partial", N: 2, Token: g.Token})
		assert.Empty(t, limiterHolds(t, db, "partial"), "a hold released to zero is deleted")
	})

	t.Run("the hold sweep removes only expired and drained holds", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		lim := newTestDBLimiter(t, db, DBLimiterConfig{MaxConcurrent: 100, HoldTTL: time.Hour})
		ctx := atLimiterTime(0)
		var tokens []string
		for range 4 {
			g, err := lim.Acquire(ctx, "sweep", 1)
			require.NoError(t, err)
			tokens = append(tokens, g.Token)
		}
		mustExec(t, db, `UPDATE limiter_holds SET expires_at = $1 WHERE token = $2`, limiterBase.Add(-time.Second), tokens[0])
		mustExec(t, db, `UPDATE limiter_holds SET n = $1 WHERE token = $2`, 0, tokens[1])
		mustExec(t, db, `UPDATE limiter_holds SET expires_at = $1 WHERE token = $2`, limiterBase, tokens[2])

		reaped, err := lim.Sweep(ctx)
		require.NoError(t, err)
		assert.Equal(t, 2, reaped, "the expired and the drained holds")
		left := limiterHolds(t, db, "sweep")
		assert.Len(t, left, 2)
		assert.Contains(t, left, tokens[2], "a hold expiring at the sweep's instant is not yet expired")
		assert.Contains(t, left, tokens[3])
	})

	t.Run("the seed keeps an existing bucket's overrides", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		lim := newTestDBLimiter(t, db, DBLimiterConfig{MaxConcurrent: 5, HoldTTL: time.Minute})
		first, err := lim.Acquire(atLimiterTime(0), "seeded", 1)
		require.NoError(t, err)
		require.Equal(t, 1, first.N)
		one := 1
		require.NoError(t, SetLimiterBudget(context.Background(), db, "seeded", LimiterBudget{MaxConcurrent: &one}))

		second, err := lim.Acquire(atLimiterTime(time.Second), "seeded", 1)
		require.NoError(t, err)
		assert.Zero(t, second.N, "the override survives the next acquire's seed, and applies")
		bucket := limiterBucket(t, db, "seeded")
		require.NotNil(t, bucket.MaxConcurrentOverride)
		assert.Equal(t, 1, *bucket.MaxConcurrentOverride)
	})

	t.Run("a grant stamps the bucket and its hold from the context's clock", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		lim := newTestDBLimiter(t, db, DBLimiterConfig{
			Rate: 10, Interval: time.Second, MaxConcurrent: 5, HoldTTL: time.Minute,
		})
		now := hotPathClock()
		g, err := lim.Acquire(clock.WithClock(context.Background(), clock.NewFixedClock(now)), "stamped", 2)
		require.NoError(t, err)
		require.Equal(t, 2, g.N)

		bucket := limiterBucket(t, db, "stamped")
		assert.True(t, now.Equal(bucket.RefilledAt), "refilled_at: %v", bucket.RefilledAt)
		assert.True(t, now.Equal(bucket.UpdatedAt), "updated_at: %v", bucket.UpdatedAt)
		assert.Equal(t, 8, bucket.Tokens, "the burst of ten, less the grant")
		assert.Nil(t, bucket.MaxConcurrentOverride)
		assert.Nil(t, bucket.RateOverride)
		assert.Nil(t, bucket.BurstOverride)
		hold := limiterHolds(t, db, "stamped")[g.Token]
		assert.Equal(t, 2, hold.N)
		assert.True(t, now.Add(time.Minute).Equal(hold.ExpiresAt), "expires_at: %v", hold.ExpiresAt)
		assert.True(t, now.Add(time.Minute).Equal(g.ExpiresAt))
	})
}
