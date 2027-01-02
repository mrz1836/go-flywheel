//go:build loadtest && !previous

package main

import (
	"context"
	"errors"
	"fmt"

	flywheel "github.com/mrz1836/go-flywheel"
)

// limitName is the limit of every job that is under one. Its keys are k0, k1 and so on.
const limitName = "limits"

// This tree's side of a comparison, and of what it measures alone.
func init() {
	gates["limit"] = gate{
		// Each key has its row, and Cap jobs that may start. The rest are held for it.
		seed: func(ctx context.Context, db flywheel.Executor, r round) error {
			_, err := db.Exec(ctx, `INSERT INTO job_keys (name, key, updated_at)
				SELECT $1, 'k' || i, now() FROM generate_series(0, $2::int - 1) i`, limitName, r.Keys)
			free, under := r.Cap*r.Keys, fmt.Sprintf(", '%s', 'k' || i %% %d", limitName, r.Keys)
			return errors.Join(err, flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{limitName: {MaxConcurrent: r.Cap}}),
				insertJobs(ctx, db, free, "'available'", ", limit_name, limit_key", under),
				insertJobs(ctx, db, r.Jobs-free, "'held'", ", limit_name, limit_key, held_at, hold_reason", under+", now(), 'limit'"))
		},
		opts: func(i int, r round) flywheel.InsertOpts {
			return flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: limitName, Key: fmt.Sprintf("k%d", i%r.Keys)}}
		},
		// The nth job of a key to get in has the place of the one that was the (n-cap)th to end.
		gap: `WITH ends AS (
    SELECT j.limit_key, r.finished_at, row_number() OVER (PARTITION BY j.limit_key ORDER BY r.finished_at) AS n
    FROM job_runs r JOIN jobs j ON j.id = r.job_id WHERE j.limit_name IS NOT NULL AND r.outcome = 'success'
), starts AS (
    SELECT limit_key, scheduled_at, row_number() OVER (PARTITION BY limit_key ORDER BY scheduled_at) AS n
    FROM jobs WHERE limit_name IS NOT NULL AND held_at IS NULL
) SELECT COALESCE(1000 * percentile_cont(0.5) WITHIN GROUP (ORDER BY gap), 0), COALESCE(1000 * percentile_cont(0.99) WITHIN GROUP (ORDER BY gap), 0)
FROM (SELECT extract(epoch FROM s.scheduled_at - e.finished_at) AS gap FROM ends e JOIN starts s ON s.limit_key = e.limit_key AND s.n = e.n + $1::int) g`,
	}
}
