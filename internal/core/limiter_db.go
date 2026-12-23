package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/bits"
	"time"

	"github.com/mrz1836/go-foundation/ids"
)

// defaultLimiterSweepBatch bounds how many expired holds one Sweep transaction
// reclaims. Like the retention and lease-sweep bounds it is a ceiling, not a knob
// to switch off: it caps transaction duration and, on PostgreSQL, the delete's
// bind-parameter count.
const defaultLimiterSweepBatch = 1000

// defaultLimiterSweepInterval is the RunSweeper cadence when neither SweepInterval
// nor HoldTTL yields one — a rate-only limiter has no holds to reap, so the loop
// only needs a sane non-zero tick.
const defaultLimiterSweepInterval = time.Minute

// DBLimiterConfig configures a NewDBLimiter.
type DBLimiterConfig struct {
	// Rate and Burst define refill, exactly as for the token bucket: Rate tokens
	// per Interval, capped at Burst (which defaults to Rate). A zero Rate disables
	// rate limiting.
	Rate     int
	Interval time.Duration
	Burst    int
	// MaxConcurrent, when > 0, caps simultaneous holders across every process
	// sharing the database. It requires a positive HoldTTL.
	MaxConcurrent int
	// HoldTTL bounds how long one grant's concurrency reservation survives without a
	// Release — the crashed-holder case. It is required when MaxConcurrent is set,
	// and must exceed the longest expected job: a TTL shorter than the work reclaims
	// capacity from a healthy holder and over-admits. A holder that outlives its TTL
	// keeps running (its lease, not the limiter, governs a running job); it loses
	// only its reservation, and the limiter may over-admit until it releases.
	HoldTTL time.Duration
	// SweepInterval is how often RunSweeper reclaims expired holds. Zero derives it
	// from HoldTTL. The sweeper is an optimization only — Acquire reclaims a
	// resource's expired holds inline before counting, so correctness never depends
	// on it running.
	SweepInterval time.Duration
}

// DBLimiter is a Limiter backed by two tables, correct across every process
// sharing one database. It is the reference implementation of a shared gate, not a
// high-throughput one: every Acquire is a database round trip, so it suits budgets
// in the tens-to-hundreds per second rather than the thousands.
//
// Capacity is reclaimed by TTL as well as by Release, so a process that dies
// holding permits does not permanently reduce the budget. The bucket row is the
// per-resource mutex — locked for the whole of Acquire's reclaim, count, and
// grant — which is what makes the count correct under READ COMMITTED.
//
// NewDBLimiter starts no goroutine. The sweeper is host-driven: call RunSweeper to
// run it, or leave it off and rely on Acquire's inline reclaim.
type DBLimiter struct {
	db            Executor
	rate          int
	interval      time.Duration
	burst         int
	maxConcurrent int
	holdTTL       time.Duration
	sweepInterval time.Duration
	log           *slog.Logger
}

// NewDBLimiter returns a DBLimiter over db. It returns an error for a
// configuration that could never admit work — a negative field, a positive Rate
// with a non-positive Interval, or MaxConcurrent without the HoldTTL that bounds
// its reservations. Every Acquire, Release and hold-sweep batch begins a
// transaction on db, so db must be able to begin one (a Beginner, such as a
// wrapped pool): an executor on a transaction is refused with a
// *ValidationError naming DB.
func NewDBLimiter(db Executor, cfg DBLimiterConfig) (*DBLimiter, error) {
	if db == nil {
		return nil, errors.New("flywheel: NewDBLimiter: db is nil")
	}
	db = withSQLiteTimes(db)
	if err := requireBeginner("DB", db); err != nil {
		return nil, err
	}
	switch {
	case cfg.Rate < 0 || cfg.Burst < 0 || cfg.MaxConcurrent < 0:
		return nil, fmt.Errorf("flywheel: NewDBLimiter: rate, burst, and max concurrent must not be negative")
	case cfg.Rate > 0 && cfg.Interval <= 0:
		return nil, fmt.Errorf("flywheel: NewDBLimiter: a positive Rate requires a positive Interval")
	case cfg.MaxConcurrent > 0 && cfg.HoldTTL <= 0:
		return nil, fmt.Errorf("flywheel: NewDBLimiter: MaxConcurrent requires a positive HoldTTL")
	}
	burst := cfg.Burst
	if cfg.Rate > 0 && burst <= 0 {
		burst = cfg.Rate
	}
	sweepInterval := orDuration(cfg.SweepInterval, cfg.HoldTTL)
	sweepInterval = orDuration(sweepInterval, defaultLimiterSweepInterval)
	return &DBLimiter{
		db:            db,
		rate:          cfg.Rate,
		interval:      cfg.Interval,
		burst:         burst,
		maxConcurrent: cfg.MaxConcurrent,
		holdTTL:       cfg.HoldTTL,
		sweepInterval: sweepInterval,
		log:           slog.Default(),
	}, nil
}

// ensure DBLimiter satisfies Limiter.
var _ Limiter = (*DBLimiter)(nil)

// Acquire grants up to n permits against resource in one transaction. A limiter
// configured with no cap and neither a positive Interval nor a positive HoldTTL
// short-circuits with no round trip: no override could apply to it. Otherwise
// it locks the resource's bucket row (the per-resource mutex) and reads the
// overrides SetLimiterBudget set on it, each one set replacing its configured
// value for this Acquire: a Rate override when the limiter has a positive
// Interval, a MaxConcurrent override when it has a positive HoldTTL, and a
// Burst override always. With no cap in force it grants the ask. With one, it
// refills the integer token count carrying the sub-token remainder forward in
// refilled_at, clamps the tokens to the burst in force, reclaims the resource's
// expired holds inline, counts the live holds, grants the minimum of the ask,
// the tokens, and the concurrency headroom, and — when a concurrency cap is in
// force and the grant is positive — records one hold row carrying the whole
// grant under a minted token. A concurrency cap lowered below what is held
// grants nothing until enough holds are released or expire; it never revokes
// one.
//
// The transaction is one inTx begins on the limiter's executor, so a SQLite
// DSN's _txlock=immediate takes the write lock at its BEGIN, and its statements
// are plain SQL on that transaction: seedBucketSQL, lockBucket, then, with a cap in force,
// reclaimHoldsSQL and heldPermitsSQL, updateBucketSQL, and insertHoldSQL for a
// positive grant under a concurrency cap. Every time they write, and every
// refill and expiry they compute, counts from now: the context's clock when it
// carries one, else on PostgreSQL the database's now(), which lockBucket reads
// with the bucket, and on SQLite the process's.
//
//nolint:gocognit,gocyclo // one transaction with the cohesive refill/reclaim/grant steps
func (l *DBLimiter) Acquire(ctx context.Context, resource string, n int) (Grant, error) {
	if n <= 0 {
		return Grant{Resource: resource}, nil
	}
	if !l.readsBucket() {
		return Grant{Resource: resource, N: n}, nil
	}
	var g Grant
	err := inTx(ctx, l.db, func(ex Executor) error {
		// (1) Insert-first, then lock. The bucket row is the per-resource mutex, held
		// even when Rate is zero, so reclaim + count + grant serialize per resource.
		clk := clockOf(ctx, ex)
		var sa sqlArgs
		seed := fmt.Sprintf(seedBucketSQL, sa.bind(resource), sa.bind(l.burst), sa.now(clk), sa.now(clk))
		if _, err := ex.Exec(ctx, seed, sa.vals...); err != nil {
			return fmt.Errorf("seed bucket: %w", err)
		}
		locked, dbNow, err := l.lockBucket(ctx, ex, resource)
		if err != nil {
			return err
		}
		// Every time the grant computes and writes counts from now: on PostgreSQL,
		// unless the context carries a clock, the database's now(), which the lock
		// read with the bucket.
		now := clk.at
		if clk.server {
			now = dbNow.In(now.Location())
		}
		c := l.capsFor(locked)
		if c.rate <= 0 && c.maxConcurrent <= 0 {
			g = Grant{Resource: resource, N: n}
			return nil
		}

		// (2) Refill, carrying the fraction forward in refilled_at, and hold the
		// tokens to the burst in force, so a lowered burst applies at once.
		l.refill(&locked, now)
		if c.rate > 0 && locked.Tokens > c.burst {
			locked.Tokens = c.burst
		}

		// (3) Reclaim this resource's expired holds inline, before counting, so
		// self-healing does not depend on the sweeper running.
		held := 0
		if c.maxConcurrent > 0 {
			if _, err := ex.Exec(ctx, reclaimHoldsSQL, resource, now); err != nil {
				return fmt.Errorf("reclaim expired holds: %w", err)
			}
			// (4) held = SUM(n) over the survivors.
			var total int64
			if err := ex.QueryRow(ctx, heldPermitsSQL, resource).Scan(&total); err != nil {
				return fmt.Errorf("count holds: %w", err)
			}
			held = int(total)
		}

		// (5) granted = min(ask, tokens, headroom), floored at zero.
		granted := n
		if c.rate > 0 && granted > locked.Tokens {
			granted = locked.Tokens
		}
		if c.maxConcurrent > 0 {
			if room := c.maxConcurrent - held; granted > room {
				granted = room
			}
		}
		if granted < 0 {
			granted = 0
		}

		// Persist the refill even on a zero grant: the tokens accrued and the
		// carried refilled_at must not be lost to a denial.
		if c.rate > 0 {
			locked.Tokens -= granted
		}
		var a sqlArgs
		set := setList(&a, map[string]any{"tokens": locked.Tokens, "refilled_at": locked.RefilledAt, "updated_at": now})
		if _, err := ex.Exec(ctx, fmt.Sprintf(updateBucketSQL, set, a.bind(resource)), a.vals...); err != nil {
			return fmt.Errorf("persist bucket: %w", err)
		}

		g = Grant{Resource: resource, N: granted}
		if granted == 0 {
			g.RetryAfter = l.retryAfter(locked.Tokens, now, locked.RefilledAt, c)
			return nil
		}
		if c.maxConcurrent > 0 {
			token := ids.NewID()
			expiresAt := now.Add(l.holdTTL)
			if _, err := ex.Exec(ctx, insertHoldSQL, token, resource, granted, expiresAt); err != nil {
				return fmt.Errorf("record hold: %w", err)
			}
			g.Token = token
			g.ExpiresAt = expiresAt
		}
		if granted < n {
			g.RetryAfter = l.retryAfter(locked.Tokens, now, locked.RefilledAt, c)
		}
		return nil
	})
	if err != nil {
		// N==0 on error: never a partial grant alongside a failure, so the runner's
		// fail-closed path cannot leak a permit.
		return Grant{}, fmt.Errorf("flywheel: limiter acquire: %w", err)
	}
	return g, nil
}

// lockBucket loads the resource's bucket row for update, on ex, the Acquire's
// transaction: lockBucketSQL, every column read by position. The FOR UPDATE
// clause is PostgreSQL-only: SQLite has no row lock, but the library opens it
// with _txlock=immediate so a plain managed transaction is already a BEGIN
// IMMEDIATE that serializes writers — the same idiom the barrier's parent lock
// uses. A resource with no bucket row fails with an error satisfying
// errors.Is(err, sql.ErrNoRows).
//
// On PostgreSQL it also reads the transaction's now(), which it returns, so a
// grant that counts from the database's clock costs no statement of its own; on
// SQLite the time is zero.
func (l *DBLimiter) lockBucket(ctx context.Context, ex Executor, resource string) (limiterBucketRow, time.Time, error) {
	var (
		row limiterBucketRow
		now time.Time
	)
	dest := []any{
		&row.Resource, &row.Tokens, &row.RefilledAt, &row.UpdatedAt,
		&row.MaxConcurrentOverride, &row.RateOverride, &row.BurstOverride,
	}
	q := lockBucketSQL
	if dialectOf(ex) == DialectPostgres {
		q, dest = lockBucketNowSQL, append(dest, &now)
	}
	if err := ex.QueryRow(ctx, q, resource).Scan(dest...); err != nil {
		return limiterBucketRow{}, time.Time{}, fmt.Errorf("lock bucket: %w", err)
	}
	return row, now, nil
}

// The statements of an Acquire, a Release and the hold sweep. The bucket and
// hold tables have no soft delete, so each delete removes its rows.
const (
	// seedBucketSQL writes a resource's bucket, full, unless it has one: an
	// existing bucket keeps its tokens and its overrides. Its values are the
	// resource, the tokens, and now twice, as dbClock writes it.
	seedBucketSQL = `INSERT INTO limiter_buckets (resource, tokens, refilled_at, updated_at) ` +
		`VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING`
	// lockBucketSQL reads a resource's bucket; PostgreSQL appends FOR UPDATE.
	lockBucketSQL = `SELECT resource, tokens, refilled_at, updated_at, max_concurrent_override, rate_override, ` +
		`burst_override FROM limiter_buckets WHERE resource = $1 LIMIT 1`
	// lockBucketNowSQL is lockBucketSQL on PostgreSQL, for update, with the
	// transaction's now() after the bucket's columns.
	lockBucketNowSQL = `SELECT resource, tokens, refilled_at, updated_at, max_concurrent_override, rate_override, ` +
		`burst_override, now() FROM limiter_buckets WHERE resource = $1 LIMIT 1 FOR UPDATE`
	// reclaimHoldsSQL deletes a resource's holds that expired before $2.
	reclaimHoldsSQL = `DELETE FROM limiter_holds WHERE resource = $1 AND expires_at < $2`
	// heldPermitsSQL sums the permits a resource's holds take.
	heldPermitsSQL = `SELECT COALESCE(SUM(n), 0) FROM limiter_holds WHERE resource = $1`
	// updateBucketSQL writes a bucket's refill: the first %s is the SET list
	// (setList), the second the resource.
	updateBucketSQL = `UPDATE limiter_buckets SET %s WHERE resource = %s`
	// insertHoldSQL records one grant's concurrency hold.
	insertHoldSQL = `INSERT INTO limiter_holds (token, resource, n, expires_at) VALUES ($1, $2, $3, $4)`
	// releaseHoldSQL returns $1 permits of a hold, in one expression, so a
	// concurrent release is never lost.
	releaseHoldSQL = `UPDATE limiter_holds SET n = n - $1 WHERE token = $2`
	// deleteDrainedHoldSQL deletes a hold that has no permits left.
	deleteDrainedHoldSQL = `DELETE FROM limiter_holds WHERE token = $1 AND n <= 0`
	// expiredHoldsSQL reads up to a limit (%d, written into the text) of the
	// tokens of holds that expired before $1 or have no permits left.
	expiredHoldsSQL = `SELECT token FROM limiter_holds WHERE expires_at < $1 OR n <= 0 LIMIT %d`
	// deleteHoldsSQL deletes the holds whose tokens %s lists.
	deleteHoldsSQL = `DELETE FROM limiter_holds WHERE token IN %s`
)

// Release returns a grant's concurrency permits in one transaction: it decrements
// the hold's n atomically, then deletes the row once it reaches zero. It is a
// no-op for a grant with no token, and — because the decrement is a single
// expression, not a read-modify-write — it neither loses a concurrent decrement
// nor errors when the row is already gone. It is errorless by contract: a failure
// is logged, and the stranded capacity self-heals via the TTL.
//
// Its two statements, releaseHoldSQL and deleteDrainedHoldSQL, are plain SQL in
// a transaction inTx opens. Neither writes a time: the hold has no
// updated_at, and the bucket is not touched.
func (l *DBLimiter) Release(ctx context.Context, g Grant) {
	if g.N <= 0 || g.Token == "" {
		return
	}
	err := inTx(ctx, l.db, func(ex Executor) error {
		if _, err := ex.Exec(ctx, releaseHoldSQL, g.N, g.Token); err != nil {
			return err
		}
		_, err := ex.Exec(ctx, deleteDrainedHoldSQL, g.Token)
		return err
	})
	if err != nil {
		l.log.WarnContext(ctx, "flywheel: limiter release failed; capacity self-heals via TTL",
			slog.String("resource", g.Resource), slog.String("token", g.Token), slog.String("error", err.Error()))
	}
}

// limiterCaps is the budget one Acquire applies: the configured values, with
// each override set on the bucket row in place of its own where the limiter
// can apply it (see capsFor).
type limiterCaps struct {
	rate          int
	burst         int
	maxConcurrent int
}

// readsBucket reports whether Acquire reads the bucket row: whenever a cap is
// configured, and whenever an override could turn one on — a rate override
// needs a positive Interval to refill against, and a concurrency override a
// positive HoldTTL to bound its holds. A limiter with none of them admits with
// no round trip.
func (l *DBLimiter) readsBucket() bool {
	return l.rate > 0 || l.maxConcurrent > 0 || l.interval > 0 || l.holdTTL > 0
}

// capsFor resolves the budget to apply from the configured values and the
// overrides on b. A Rate override applies only with a positive Interval, and a
// MaxConcurrent override only with a positive HoldTTL: without the first there
// is nothing to refill against, and without the second a hold would lapse at
// once and over-admit. A Burst override always applies; without one the burst
// is the configured one, or the rate in force when that is zero.
func (l *DBLimiter) capsFor(b limiterBucketRow) limiterCaps {
	c := limiterCaps{rate: l.rate, burst: l.burst, maxConcurrent: l.maxConcurrent}
	if b.RateOverride != nil && l.interval > 0 {
		c.rate = *b.RateOverride
	}
	if b.MaxConcurrentOverride != nil && l.holdTTL > 0 {
		c.maxConcurrent = *b.MaxConcurrentOverride
	}
	switch {
	case b.BurstOverride != nil:
		c.burst = *b.BurstOverride
	case c.burst <= 0:
		c.burst = c.rate
	}
	return c
}

// refill adds the whole tokens accrued since refilled_at, capped at the burst
// in force, and advances refilled_at by exactly the time those tokens cost —
// carrying the sub-token remainder forward rather than discarding it, which is
// what keeps the integer bucket's long-run rate exact. When the bucket fills,
// refilled_at snaps to now (a full bucket has no fraction to keep). The rate
// and burst in force are b's, after its overrides (capsFor).
func (l *DBLimiter) refill(b *limiterBucketRow, now time.Time) {
	c := l.capsFor(*b)
	if c.rate <= 0 {
		return
	}
	elapsed := now.Sub(b.RefilledAt)
	if elapsed <= 0 {
		return
	}
	// Time to fill the whole bucket from empty: past it the bucket is full, so the
	// tokens computed below stay under the burst. A product here passes an int64 of
	// nanoseconds on an ordinary quota (5,000 per 30 days), hence mulDiv.
	burstTime := time.Duration(mulDiv(int64(c.burst), int64(l.interval), int64(c.rate)))
	if elapsed >= burstTime {
		b.Tokens = c.burst
		b.RefilledAt = now
		return
	}
	add := int(mulDiv(int64(elapsed), int64(c.rate), int64(l.interval)))
	if add <= 0 {
		return // less than one token's worth elapsed; keep refilled_at so the fraction carries
	}
	if add >= c.burst-b.Tokens {
		b.Tokens = c.burst
		b.RefilledAt = now
		return
	}
	b.Tokens += add
	b.RefilledAt = b.RefilledAt.Add(time.Duration(mulDiv(int64(add), int64(l.interval), int64(c.rate))))
}

// mulDiv is a*b/c, rounded down, with the product taken at 128 bits, so it is
// exact wherever the quotient fits an int64 and math.MaxInt64 where it does not.
// c is positive; a or b at or below zero is zero.
func mulDiv(a, b, c int64) int64 {
	if a <= 0 || b <= 0 {
		return 0
	}
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	if hi >= uint64(c) {
		return math.MaxInt64 // the quotient is past 64 bits, which Div64 refuses
	}
	q, _ := bits.Div64(hi, lo, uint64(c))
	return int64(min(q, math.MaxInt64)) //nolint:gosec // held to an int64 by the min
}

// retryAfter is the exact wait to the next whole token, given the post-refill
// token count and refilled_at. It returns zero when rate limiting is disabled or a
// whole token is already available — a concurrency-bound denial, which the caller
// cannot time and so falls back to its poll interval.
func (l *DBLimiter) retryAfter(tokens int, now, refilledAt time.Time, c limiterCaps) time.Duration {
	if c.rate <= 0 || tokens >= 1 {
		return 0
	}
	perToken := time.Duration(int64(l.interval) / int64(c.rate))
	if wait := refilledAt.Add(perToken).Sub(now); wait > 0 {
		return wait
	}
	return 0
}

// Sweep reclaims expired and drained holds in bounded batches, returning how many
// rows it deleted across every batch. It is a pure optimization — Acquire's inline
// reclaim (step 3) is what makes over-admission self-heal — so a host may run it,
// on RunSweeper or its own scheduler, or never.
//
// It reaps a hold whose lease has expired or whose n has fallen to zero (a fully
// released grant whose delete lost a race). Each batch is its own transaction, so
// a deep backlog never becomes one lock-holding statement; a short batch ends the
// pass.
func (l *DBLimiter) Sweep(ctx context.Context) (int, error) {
	// One now for every batch: the database's on PostgreSQL, unless the context
	// carries a clock.
	now, err := clockOf(ctx, l.db).read(ctx, l.db)
	if err != nil {
		return 0, fmt.Errorf("flywheel: limiter sweep: %w", err)
	}
	total := 0
	for {
		if err := ctx.Err(); err != nil {
			return total, fmt.Errorf("flywheel: limiter sweep cancelled after %d reclaimed: %w", total, err)
		}
		n, err := l.sweepBatch(ctx, now, defaultLimiterSweepBatch)
		total += n
		if err != nil {
			return total, err
		}
		if n < defaultLimiterSweepBatch {
			return total, nil
		}
	}
}

// sweepBatch reclaims one bounded batch inside a single transaction, selecting the
// tokens to reap then deleting by id — the retention shape, not DELETE ... LIMIT,
// which SQLite does not accept without a compile-time option. The transaction is
// one inTx opens; its two statements, expiredHoldsSQL and deleteHoldsSQL, are
// plain SQL on it, and the count is the rows the delete affected.
func (l *DBLimiter) sweepBatch(ctx context.Context, now time.Time, limit int) (int, error) {
	var deleted int
	err := inTx(ctx, l.db, func(ex Executor) error {
		tokens, err := expiredHoldTokens(ctx, ex, now, limit)
		if err != nil {
			return fmt.Errorf("find expired holds: %w", err)
		}
		if len(tokens) == 0 {
			return nil
		}
		var a sqlArgs
		n, err := ex.Exec(ctx, fmt.Sprintf(deleteHoldsSQL, a.bindList(tokens)), a.vals...)
		if err != nil {
			return fmt.Errorf("delete expired holds: %w", err)
		}
		deleted = int(n)
		return nil
	})
	if err != nil {
		return 0, fmt.Errorf("flywheel: limiter sweep: %w", err)
	}
	return deleted, nil
}

// expiredHoldTokens reads expiredHoldsSQL on ex, and closes its rows before it
// returns, so the delete can run on the same transaction.
func expiredHoldTokens(ctx context.Context, ex Executor, now time.Time, limit int) ([]string, error) {
	rows, err := ex.Query(ctx, fmt.Sprintf(expiredHoldsSQL, limit), now)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var tokens []string
	for rows.Next() {
		var token string
		if err := rows.Scan(&token); err != nil {
			return nil, err
		}
		tokens = append(tokens, token)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return tokens, rows.Close()
}

// RunSweeper runs Sweep on the configured interval until ctx is cancelled. It
// blocks, like Scheduler.Run, so a host starts it on its own goroutine. The
// interval is synchronous — one Sweep completes before the next tick — so a slow
// pass cannot overlap itself. A sweep failure is logged and the loop carries on,
// because the inline reclaim keeps correctness independent of it.
func (l *DBLimiter) RunSweeper(ctx context.Context) {
	ticker := time.NewTicker(l.sweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if _, err := l.Sweep(ctx); err != nil && ctx.Err() == nil {
				l.log.WarnContext(ctx, "flywheel: limiter sweep failed", slog.String("error", err.Error()))
			}
		}
	}
}

// LimiterBudget is a shared limiter resource's overrides: each field set
// replaces the DBLimiter's configured value of the same name on every Acquire
// against the resource, in every process sharing the database; a nil field
// keeps the configured value. A Rate override applies only to a limiter
// configured with a positive Interval, and a MaxConcurrent override only to one
// configured with a positive HoldTTL.
type LimiterBudget struct {
	MaxConcurrent *int `json:"max_concurrent,omitempty"`
	Rate          *int `json:"rate,omitempty"`
	Burst         *int `json:"burst,omitempty"`
}

// equal reports whether b and o set the same overrides to the same values.
func (b LimiterBudget) equal(o LimiterBudget) bool {
	same := func(x, y *int) bool { return (x == nil) == (y == nil) && (x == nil || *x == *y) }
	return same(b.MaxConcurrent, o.MaxConcurrent) && same(b.Rate, o.Rate) && same(b.Burst, o.Burst)
}

// overrides is the budget a bucket row stores.
func (b limiterBucketRow) overrides() LimiterBudget {
	return LimiterBudget{MaxConcurrent: b.MaxConcurrentOverride, Rate: b.RateOverride, Burst: b.BurstOverride}
}

// SetLimiterBudget sets resource's overrides to b, replacing all three: a field
// set overrides its configured value from the next Acquire on, in every process
// sharing db, with no deploy, and a nil field clears its override, so the zero
// LimiterBudget clears them all. It changes caps, never holds: a MaxConcurrent
// lowered below what is held grants nothing new until enough holds are released
// or expire, and revokes none. Overrides are values from 1 up; to stop a
// resource, pause the queues that use it.
//
// The resource must have limiter state — a limiter_buckets row, which a
// DBLimiter writes on its first Acquire, and which ListLimiters lists — since
// only the limiter knows what a new bucket starts with, and a resource no
// limiter uses is almost always a misspelling.
//
// It locks the resource's bucket row (on PostgreSQL; SQLite serializes
// writers) and writes the three override columns, with updated_at stamped from
// the local wall clock. In the same transaction — a savepoint when db is a caller's
// transaction — it writes one AuditLimitsSet entry for the resource
// (AuditTargetLimiter) to the control history, with the overrides before and
// after as "from" and "to", attributed to the context's actor (WithActor; the
// system when there is none), and runs the context's audit hook; a hook that
// fails rolls the change back. A call that sets the overrides already set
// changes nothing and records nothing.
//
// An empty resource is refused with a *ValidationError naming "resource", a
// field set below 1 with one naming "max_concurrent", "rate", or "burst", and
// an actor the history can't record with one naming its field, each before
// anything is read or written; a resource with no limiter state is refused with
// one naming "resource", and nothing is written.
func SetLimiterBudget(ctx context.Context, db Executor, resource string, b LimiterBudget) error {
	if db == nil {
		return errors.New("flywheel: SetLimiterBudget: db is nil")
	}
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	if resource == "" {
		return newValidationError("resource", "is required")
	}
	for _, f := range []struct {
		field string
		value *int
	}{{"max_concurrent", b.MaxConcurrent}, {"rate", b.Rate}, {"burst", b.Burst}} {
		if f.value != nil && *f.value < 1 {
			return newValidationError(f.field, "must be at least 1")
		}
	}

	var refused error
	err = inTx(ctx, db, func(ex Executor) error {
		q := lockBucketSQL
		if dialectOf(ex) == DialectPostgres {
			q += " FOR UPDATE"
		}
		var row limiterBucketRow
		switch err := ex.QueryRow(ctx, q, resource).Scan(
			&row.Resource, &row.Tokens, &row.RefilledAt, &row.UpdatedAt,
			&row.MaxConcurrentOverride, &row.RateOverride, &row.BurstOverride,
		); {
		case errors.Is(err, sql.ErrNoRows):
			refused = newValidationError("resource", "has no limiter state: a DBLimiter creates it on its first Acquire")
			return nil
		case err != nil:
			return err
		}
		before := row.overrides()
		if before.equal(b) {
			return nil
		}
		var a sqlArgs
		set := setList(&a, map[string]any{
			"max_concurrent_override": b.MaxConcurrent,
			"rate_override":           b.Rate,
			"burst_override":          b.Burst,
			// The stamp GORM's Updates added to a column map that left it out:
			// the local wall clock, GORM's default NowFunc, not the context's
			// clock, unless the database's now() decides.
			"updated_at": clockAt(ctx, ex, time.Now().Local()).value(),
		})
		if _, err := ex.Exec(ctx, fmt.Sprintf(updateBucketSQL, set, a.bind(resource)), a.vals...); err != nil {
			return err
		}
		return recordAudit(ctx, ex, actor, clockOf(ctx, ex), []auditChange{{
			target: AuditTargetLimiter, targetID: resource, action: AuditLimitsSet,
			details: map[string]any{"from": before, "to": b},
		}})
	})
	if err != nil {
		return fmt.Errorf("flywheel: set limiter budget %q: %w", resource, err)
	}
	return refused
}
