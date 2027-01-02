package core

import (
	"context"
	"fmt"
	"time"

	"github.com/mrz1836/go-foundation/ids"
)

// postgresDriver is the PostgreSQL Driver implementation. It claims jobs with a
// single CTE statement using FOR NO KEY UPDATE SKIP LOCKED, so N executors poll the
// same table with zero blocking and no double-execution: a claimant skips rows
// another transaction already holds instead of queueing behind them.
type postgresDriver struct {
	baseDriver
}

// NewPostgresDriver returns a Driver backed by a PostgreSQL connection, with the
// default batching options.
func NewPostgresDriver(db Executor) Driver {
	return NewPostgresDriverWithOptions(db, DriverOpts{})
}

// NewPostgresDriverWithOptions returns a Driver backed by a PostgreSQL
// connection, with opts controlling its batching. A zero opts is exactly
// NewPostgresDriver.
func NewPostgresDriverWithOptions(db Executor, opts DriverOpts) Driver {
	return &postgresDriver{baseDriver{db: withSQLiteTimes(db), opts: opts}}
}

// Sweep reclaims expired leases in bounded batches, each taken with
// FOR NO KEY UPDATE SKIP LOCKED.
//
// SKIP LOCKED is what makes two concurrent sweeps safe: each takes a disjoint
// batch instead of one blocking on the other's row locks for a whole
// transaction. With the election on, only the leading Scheduler's Run sweeps;
// a sweep beside it, a host's own Sweep call or a Scheduler with ElectionOff, is
// then a throughput cost rather than an outage.
func (d *postgresDriver) Sweep(ctx context.Context, now time.Time) (int, error) {
	return d.sweep(ctx, now, d.reclaimExpired)
}

// reclaimExpired takes one batch of expired leases, discards each job whose
// crashed attempt was its last or spent its crash budget, returns the rest to
// available, and reports the jobs it reclaimed in reclaim order.
//
// It is one statement: the CTE selects and row-locks up to limit expired rows
// with SKIP LOCKED and decides, per row, whether the attempt that held the lease
// spent the job's budget (attempt >= max_attempts, the rule a failed attempt's
// finalize applies) or, when DriverOpts.MaxCrashes is positive, its crash budget
// (the job's earlier crashes, counted from its own runs, plus this one); the
// UPDATE then applies each row's own state, stamping finalized_at on a discard,
// and RETURNING hands back what the stub update, the sweep's report, and the
// step (afterTransitions) need. Splitting it into a SELECT and an UPDATE would hold the
// locks across a round trip for no benefit. The columns it writes are
// reclaimUpdate's and reclaimDiscardUpdate's, which SQLite applies as two
// updates.
//
// The lease is expired when leased_until is before cutoff, which is now less
// DriverOpts.ReclaimGrace; now stamps finalized_at and updated_at. When the
// Scheduler swept (callClock), the database's clock stands in for now, and the
// cutoff is its now() less the grace.
//
// The crash count is in the statement only when there is a budget, so the
// default sweep reads no run before it updates the stubs. When it is there it
// probes each reclaimed job's own runs through job_runs_job_attempt; the lock
// SKIP LOCKED takes covers the jobs rows alone.
//
// It is one statement on ex, the batch's transaction. The budget, the cutoff
// and the limit bind in the order they appear, and now's placeholder is written
// for both of its uses. The predicate carries deleted_at IS NULL, as SQLite's does: plain
// SQL inherits no soft-delete scope, and without it the sweep would reclaim
// soft-deleted running jobs. RETURNING's columns are read by position into a
// reclaimRow.
func (d *postgresDriver) reclaimExpired(
	ctx context.Context, ex Executor, now, cutoff time.Time, limit int,
) ([]reclaimedJob, error) {
	c := callClock(ctx, ex, now)
	var a sqlArgs
	spent := "attempt >= max_attempts"
	if maxCrashes := d.opts.MaxCrashes; maxCrashes > 0 {
		spent = "(attempt >= max_attempts OR 1 + (SELECT count(*) FROM job_runs r " +
			"WHERE r.job_id = jobs.id AND " + crashedRunCondition + ") >= " + a.bind(maxCrashes) + ")"
	}
	expiredBefore := a.nowPlusOr(c, -d.opts.reclaimGrace(), cutoff)
	batch, at := a.bind(limit), a.now(c)
	sql := fmt.Sprintf(`
WITH expired AS (
    SELECT id, leased_until, %[1]s AS spent FROM jobs
    WHERE state = 'running' AND leased_until < %[2]s AND deleted_at IS NULL
    ORDER BY leased_until
    LIMIT %[3]s
    FOR NO KEY UPDATE SKIP LOCKED
)
UPDATE jobs
SET state = CASE WHEN expired.spent THEN 'discarded' ELSE 'available' END,
    finalized_at = CASE WHEN expired.spent THEN %[4]s ELSE jobs.finalized_at END,
    leased_until = NULL, lease_token = NULL, updated_at = %[4]s
FROM expired
WHERE jobs.id = expired.id
RETURNING jobs.id, jobs.state, jobs.kind, jobs.queue, jobs.attempt, jobs.max_attempts, jobs.parent_job_id,
    expired.leased_until, %[5]s, jobs.limit_name, jobs.limit_key`, spent, expiredBefore, batch, at, hasNextSQL)

	reclaimed, err := queryAll(ctx, ex, func(r *reclaimRow) []any {
		return []any{
			&r.ID, &r.State, &r.Kind, &r.Queue, &r.Attempt, &r.MaxAttempts, &r.ParentJobID, &r.LeasedUntil, &r.HasNext,
			&r.LimitName, &r.LimitKey,
		}
	}, sql, a.vals...)
	if err != nil {
		return nil, fmt.Errorf("jobs: reclaim jobs: %w", err)
	}
	return inReclaimOrder(reclaimed), nil
}

// Dequeue claims up to limit ready jobs in one round trip: the CTE selects and
// row-locks the highest-priority rows with SKIP LOCKED, then the UPDATE claims
// and leases them atomically, RETURNING the claimed rows.
//
// It is one statement on the executor over the driver's handle:
//
//	WITH claimed AS (
//	    SELECT id FROM jobs
//	    WHERE state IN ('available', 'retryable', 'scheduled') AND deleted_at IS NULL
//	      AND scheduled_at <= COALESCE($1::timestamptz, now())
//	      AND CASE WHEN expires_at <= COALESCE($1::timestamptz, now()) THEN 1 ELSE 0 END <> 1
//	      AND queue IN ($2,…)
//	      [AND (executor_class = $n OR executor_class = '')]
//	    ORDER BY priority, scheduled_at LIMIT $n FOR NO KEY UPDATE SKIP LOCKED)
//	UPDATE jobs SET state = 'running', attempt = attempt + 1,
//	    leased_until = COALESCE($n::timestamptz, now() + $n::bigint * interval '1 microsecond'),
//	    lease_token = $n, updated_at = COALESCE($1::timestamptz, now())
//	FROM claimed WHERE jobs.id = claimed.id RETURNING <claimedColumns>
//
// The database's clock decides when a job is due, whether it has expired, and when
// its lease ends: $1 and the lease's expiry bind NULL, unless the context carries a
// clock of its own, whose reading they bind instead (dbClock). The queues bind one
// placeholder each, which is what lets the planner walk jobs_ready
// (docs/DATABASE.md), and now's placeholder is written for each of its uses.
//
// The expiry is a filter on the rows the walk visits (unexpiredSQL), and in no index of the
// claim's. So a claim reads past the expired jobs at the front of its queue, until the
// expiry pass has ended them (expireDue).
//
// A change to what it claims is a change to selectClaimable and canClaimSQL too.
func (d *postgresDriver) Dequeue(
	ctx context.Context, queues []string, class ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]RawJob, error) {
	if limit <= 0 || len(queues) == 0 {
		return nil, nil
	}
	c := clockOf(ctx, d.db)
	// One token per claim call, stamped on every row in the batch. See
	// RawJob.LeaseToken for why per-row generation would buy nothing.
	token := ids.NewID()

	var a sqlArgs
	at := a.now(c)
	queueIn := a.bindList(queues)
	classFilter := ""
	if !claimAny {
		classFilter = "AND (executor_class = " + a.bind(string(class)) + " OR executor_class = '')"
	}
	sql := fmt.Sprintf(`
WITH claimed AS (
    SELECT id FROM jobs
    WHERE state IN ('available', 'retryable', 'scheduled')
      AND deleted_at IS NULL
      AND scheduled_at <= %[1]s
      AND %[8]s
      AND queue IN %[2]s
      %[3]s
    ORDER BY priority, scheduled_at
    LIMIT %[4]s
    FOR NO KEY UPDATE SKIP LOCKED
)
UPDATE jobs
SET state = 'running', attempt = attempt + 1, leased_until = %[5]s, lease_token = %[6]s, updated_at = %[1]s
FROM claimed
WHERE jobs.id = claimed.id
RETURNING %[7]s`, at, queueIn, classFilter, a.bind(limit), a.nowPlus(c, lease), a.bind(token), claimedColumns(DialectPostgres),
		unexpiredSQL(at))

	ex := withSQLiteTimes(d.db)
	rows, err := ex.Query(ctx, sql, a.vals...)
	if err != nil {
		return nil, fmt.Errorf("jobs: postgres dequeue: %w", err)
	}
	defer func() { _ = rows.Close() }()

	claimed := make([]RawJob, 0, limit)
	var r claimedRow
	dest := claimedDestPostgres(&r) // one list for every row (see queryAll)
	for rows.Next() {
		r = claimedRow{}
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("jobs: postgres dequeue: %w", err)
		}
		// The RETURNING attempt is already incremented by the UPDATE. lease_token
		// is deliberately absent from RETURNING: this call minted it.
		rj, err := rawFromRow(r, r.Attempt, token)
		if err != nil {
			return nil, err
		}
		claimed = append(claimed, rj)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("jobs: postgres dequeue: %w", err)
	}
	// A Close error is not returned: the claim has committed, and dropping the
	// jobs here would leave each leased until it expires.
	return claimed, nil
}
