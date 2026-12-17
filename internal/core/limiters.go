package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// LimiterInfo is one shared limiter resource's state, read from the tables a
// DBLimiter writes: its rate bucket's tokens as last stored, the permits its
// live concurrency holds take, when the soonest of those holds lapses, and the
// overrides SetLimiterBudget set on it. A resource's configured budget is the
// host's DBLimiterConfig, so it carries none.
type LimiterInfo struct {
	Resource       string     `json:"resource"`
	Tokens         int        `json:"tokens"`                     // a rate limiter's tokens as last stored; Acquire refills before it grants
	Held           int64      `json:"held"`                       // permits held by live concurrency holds
	NextHoldExpiry *time.Time `json:"next_hold_expiry,omitempty"` // the soonest live hold's expiry; nil when nothing is held
	UpdatedAt      time.Time  `json:"updated_at"`
	// Overrides are the overrides set on the resource's bucket row, whether or
	// not a given process's limiter can apply them (a Rate override needs a
	// positive Interval, a MaxConcurrent override a positive HoldTTL).
	Overrides LimiterBudget `json:"overrides"`
}

// ListLimiters returns the state of each resource a DBLimiter has admitted
// against: one entry per limiter_buckets row, sorted by resource, at most
// MaxReadLimit of them. Held sums n over the resource's limiter_holds rows whose
// expires_at has not passed by the clock Acquire judges them by (the database's
// now() on PostgreSQL, read once, unless the context carries a clock), and
// NextHoldExpiry is the earliest of those. Tokens and UpdatedAt are as stored,
// so a rate bucket's tokens are those of its last grant, before any refill since.
// Overrides are as SetLimiterBudget last set them. The resources listed are
// exactly those SetLimiterBudget can override.
//
// It only reads: it takes no lock, opens no transaction, and leaves expired
// holds in place for Acquire or the sweeper to reclaim. A limiter with no cap
// and neither an Interval nor a HoldTTL admits without a round trip and writes
// no bucket, so it is not listed.
// It costs three reads: the buckets, one grouped sum of their live holds, and
// one ordered single-row read per held resource for its soonest expiry.
func ListLimiters(ctx context.Context, db Executor) ([]LimiterInfo, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: ListLimiters: db is nil")
	}
	ex := withSQLiteTimes(db)
	// Whether a hold is live is judged against one now: the database's on
	// PostgreSQL, read once, unless the context carries a clock.
	now, err := clockOf(ctx, ex).read(ctx, ex)
	if err != nil {
		return nil, fmt.Errorf("flywheel: ListLimiters: %w", err)
	}

	var a sqlArgs
	buckets, err := queryLimiterBuckets(ctx, ex, "SELECT resource, tokens, updated_at, max_concurrent_override, "+
		"rate_override, burst_override FROM limiter_buckets ORDER BY resource "+limitSQL(&a, dialectOf(ex), MaxReadLimit),
		a.vals)
	if err != nil {
		return nil, fmt.Errorf("flywheel: ListLimiters: read buckets: %w", err)
	}
	out := make([]LimiterInfo, len(buckets))
	if len(buckets) == 0 {
		return out, nil
	}
	resources := make([]string, len(buckets))
	for i, b := range buckets {
		resources[i] = b.Resource
		out[i] = LimiterInfo{Resource: b.Resource, Tokens: b.Tokens, UpdatedAt: b.UpdatedAt, Overrides: b.overrides()}
	}

	// Live holds are the complement of Acquire's reclaim (expires_at < now).
	a = sqlArgs{}
	held, err := sumLiveHolds(ctx, ex, "SELECT resource, COALESCE(SUM(n), 0) AS held FROM limiter_holds "+
		"WHERE resource IN "+a.bindList(resources)+" AND expires_at >= "+a.bind(now)+" GROUP BY resource", a.vals)
	if err != nil {
		return nil, fmt.Errorf("flywheel: ListLimiters: sum holds: %w", err)
	}

	for i := range out {
		if held[out[i].Resource] == 0 {
			continue
		}
		out[i].Held = held[out[i].Resource]
		// An ordered single-row read, not MIN: SQLite returns a bare aggregate over
		// a time column as text. A hold that lapsed since the sum leaves no row.
		var at time.Time
		err := ex.QueryRow(ctx, nextHoldExpirySQL, out[i].Resource, now).Scan(&at)
		switch {
		case errors.Is(err, sql.ErrNoRows):
		case err != nil:
			return nil, fmt.Errorf("flywheel: ListLimiters: read next expiry: %w", err)
		default:
			out[i].NextHoldExpiry = &at
		}
	}
	return out, nil
}

// nextHoldExpirySQL reads the soonest expiry among one resource's holds that
// have not lapsed by $2.
const nextHoldExpirySQL = `SELECT expires_at FROM limiter_holds WHERE resource = $1 AND expires_at >= $2 ` +
	`ORDER BY expires_at LIMIT 1`

// queryLimiterBuckets runs query, a read of limiter_buckets selecting resource,
// tokens, updated_at and the three overrides, on ex and returns its rows.
func queryLimiterBuckets(ctx context.Context, ex Executor, query string, args []any) ([]limiterBucketRow, error) {
	rows, err := ex.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var (
		out []limiterBucketRow
		row limiterBucketRow
	)
	dest := []any{
		&row.Resource, &row.Tokens, &row.UpdatedAt, &row.MaxConcurrentOverride, &row.RateOverride, &row.BurstOverride,
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, rows.Close()
}

// sumLiveHolds runs query, a (resource, held) sum per resource, on ex and
// returns the sums by resource.
func sumLiveHolds(ctx context.Context, ex Executor, query string, args []any) (map[string]int64, error) {
	rows, err := ex.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var (
		resource string
		n        int64
	)
	out := map[string]int64{}
	dest := []any{&resource, &n}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		out[resource] = n
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, rows.Close()
}
